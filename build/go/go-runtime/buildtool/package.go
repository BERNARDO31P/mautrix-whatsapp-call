package main

import (
	"archive/zip"
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	entryLimit    = 96 << 20
	totalLimit    = 192 << 20
	recordName    = "BUILD-RECORD.json"
	manifestName  = "SHA256SUMS"
	installerName = "install-or-upgrade.sh"
	cleanupName   = "server-cleanup.sh"
)

var (
	hashPattern     = regexp.MustCompile(`^[0-9a-f]{64}$`)
	revisionPattern = regexp.MustCompile(`^([a-f0-9]{40}|[a-f0-9]{64})$`)
	releasePattern  = regexp.MustCompile(`^mautrix-whatsapp-call-(?:go-)?[0-9]{8}-[0-9]{6}$`)
	passPattern     = regexp.MustCompile(`^--- PASS: ([^ ]+) \([0-9.]+s\)$`)
)

func releaseEntries() []string {
	names := append(slices.Clone(payload), executables...)
	names = append(names, manifestName, installerName, cleanupName)
	slices.Sort(names)
	return names
}

func openLocal(path string, max int64) (*os.File, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > max {
		return nil, fmt.Errorf("invalid local build input: %s", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	current, err := f.Stat()
	if err != nil || !os.SameFile(info, current) || current.Size() != info.Size() {
		f.Close()
		return nil, fmt.Errorf("build input changed: %s", path)
	}
	return f, nil
}

func sum(r io.Reader) (string, error) {
	h := sha256.New()
	if _, err := io.Copy(h, r); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func localSum(path string, max int64) (string, error) {
	f, err := openLocal(path, max)
	if err != nil {
		return "", err
	}
	defer f.Close()
	return sum(io.LimitReader(f, max+1))
}

func evidenceText(path string, max int64) (string, error) {
	f, err := openLocal(path, max)
	if err != nil {
		return "", err
	}
	defer f.Close()
	d, err := io.ReadAll(io.LimitReader(f, max+1))
	if int64(len(d)) > max {
		return "", errors.New("test or build evidence exceeds its size limit")
	}
	return string(d), err
}

func verifyTests(log string, required []string) error {
	result, err := evidenceText(log, 4<<20)
	if err != nil {
		return err
	}
	passed := map[string]int{}
	for _, line := range strings.Split(result, "\n") {
		line = strings.TrimSuffix(line, "\r")
		for _, bad := range []string{"--- FAIL:", "FAIL", "WARNING: DATA RACE"} {
			if strings.HasPrefix(line, bad) {
				return errors.New("Go test evidence contains a failure")
			}
		}
		if m := passPattern.FindStringSubmatch(line); m != nil {
			passed[m[1]]++
		}
	}
	var missing []string
	for _, name := range required {
		if passed[name] != 1 {
			missing = append(missing, name)
		}
	}
	slices.Sort(missing)
	if len(missing) > 0 {
		return fmt.Errorf("required Go tests did not pass exactly once: %s", strings.Join(missing, ", "))
	}
	return nil
}

func staticLinux(r io.Reader, size uint64) bool {
	var header [64]byte
	if _, err := io.ReadFull(r, header[:]); err != nil ||
		!bytes.Equal(header[:7], []byte{127, 'E', 'L', 'F', 2, 1, 1}) ||
		binary.LittleEndian.Uint16(header[16:]) != 2 || binary.LittleEndian.Uint16(header[18:]) != 62 {
		return false
	}
	off := binary.LittleEndian.Uint64(header[32:])
	width := uint64(binary.LittleEndian.Uint16(header[54:]))
	count := uint64(binary.LittleEndian.Uint16(header[56:]))
	limit := min(size, uint64(entryLimit))
	if off < 64 || width != 56 || count == 0 || count > 128 || off > limit || width*count > limit-off {
		return false
	}
	if _, err := io.CopyN(io.Discard, r, int64(off-64)); err != nil {
		return false
	}
	row := make([]byte, width)
	for range count {
		if _, err := io.ReadFull(r, row); err != nil || binary.LittleEndian.Uint32(row) == 3 {
			return false
		}
	}
	return true
}

func packagePaths(runtime, root, sdk, bridge, worker string) map[string]string {
	files := map[string]string{
		executables[0]:                    bridge,
		executables[1]:                    worker,
		"licenses/LIVEKIT-GO-LICENSE.txt": sdk,
		"bridge/Dockerfile":               filepath.Join(runtime, "Dockerfile.bridge"),
		installerName:                     filepath.Join(runtime, installerName),
		cleanupName:                       filepath.Join(runtime, "../../../deployment/mautrix-whatsapp-call", cleanupName),
	}
	for _, name := range payload {
		if files[name] != "" || name == recordName {
			continue
		}
		base := root
		if strings.HasPrefix(name, "go-runtime/") {
			base = filepath.Dir(runtime)
		}
		files[name] = filepath.Join(base, filepath.FromSlash(name))
	}
	return files
}

func expectedChecks() []string { names := slices.Clone(checks); slices.Sort(names); return names }

func buildRecord(files map[string]string, digest, tests, workerProof, bridgeProof, revision string) (map[string]any, error) {
	if !hashPattern.MatchString(digest) || (revision != "" && !revisionPattern.MatchString(revision)) {
		return nil, errors.New("invalid source evidence")
	}
	if err := verifyTests(tests, checks); err != nil {
		return nil, err
	}
	for _, proof := range []struct{ path, marker string }{
		{workerProof, "Go worker build and offline tests: PASS"},
		{bridgeProof, "Go connector build and version check: PASS"},
	} {
		text, err := evidenceText(proof.path, 1<<20)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n"), proof.marker) {
			return nil, errors.New("fresh executable proof is missing")
		}
	}
	evidence := map[string]string{}
	for k, p := range map[string]string{"race_tests": tests, "worker_build": workerProof, "bridge_build": bridgeProof} {
		var err error
		evidence[k], err = localSum(p, entryLimit)
		if err != nil {
			return nil, err
		}
	}
	bins := map[string]string{}
	for _, name := range executables {
		var err error
		bins[name], err = localSum(files[name], entryLimit)
		if err != nil {
			return nil, err
		}
	}
	r := map[string]any{"schema": 1, "backend": "go", "channel": "shadow-only", "source_sha256": digest, "evidence": evidence, "required_tests": expectedChecks(), "executables": bins}
	if revision != "" {
		r["schema"] = 2
		r["channel"] = "go-only"
		r["source_revision"] = revision
	}
	return r, nil
}

func createArchive(destination string, files map[string]string, record map[string]any) error {
	if filepath.Ext(destination) != ".zip" {
		return errors.New("invalid candidate package name")
	}
	stem := strings.TrimSuffix(filepath.Base(destination), ".zip")
	if !releasePattern.MatchString(stem) || len(files) != len(releaseEntries())-2 {
		return errors.New("candidate package name or input mismatch")
	}
	data, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	hashes := map[string]string{recordName: fmt.Sprintf("%x", sha256.Sum256(data))}
	for _, name := range releaseEntries() {
		if name == manifestName || name == recordName {
			continue
		}
		max := int64(1 << 20)
		if slices.Contains(executables, name) {
			max = entryLimit
		}
		hashes[name], err = localSum(files[name], max)
		if err != nil {
			return err
		}
	}
	var manifest strings.Builder
	for _, name := range sortedKeys(hashes) {
		fmt.Fprintf(&manifest, "%s  %s\n", hashes[name], name)
	}
	out, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0666)
	if err != nil {
		return err
	}
	z := zip.NewWriter(out)
	err = func() error {
		for _, name := range releaseEntries() {
			row := &zip.FileHeader{Name: stem + "/" + name, Method: zip.Deflate, Modified: time.Now().UTC()}
			mode := os.FileMode(0644)
			if slices.Contains(executables, name) || (name == installerName || name == cleanupName) {
				mode = 0755
			}
			row.SetMode(mode)
			w, err := z.CreateHeader(row)
			if err != nil {
				return err
			}
			switch name {
			case recordName:
				_, err = w.Write(data)
			case manifestName:
				_, err = io.WriteString(w, manifest.String())
			default:
				max := int64(1 << 20)
				if mode == 0755 {
					max = entryLimit
				}
				f, e := openLocal(files[name], max)
				if e != nil {
					return e
				}
				_, err = io.Copy(w, io.LimitReader(f, max+1))
				err = errors.Join(err, f.Close())
			}
			if err != nil {
				return err
			}
		}
		return nil
	}()
	err = errors.Join(err, z.Close(), out.Close())
	if err == nil {
		err = verifyArchive(destination)
	}
	if err != nil {
		os.Remove(destination)
	}
	return err
}

func indexArchive(z *zip.ReadCloser) (map[string]*zip.File, error) {
	wanted := releaseEntries()
	// Accept only the complete current layout or one of the two known
	// older layouts. No scripts may be substituted across layouts.
	switch len(wanted) - len(z.File) {
	case 0:
	case 1:
		wanted = slices.DeleteFunc(wanted, func(name string) bool { return name == cleanupName })
	case 2:
		wanted = slices.DeleteFunc(wanted, func(name string) bool { return name == cleanupName || name == installerName })
	default:
		return nil, errors.New("candidate archive layout mismatch")
	}
	var stem string
	var total uint64
	files := map[string]*zip.File{}
	for _, f := range z.File {
		prefix, name, found := strings.Cut(f.Name, "/")
		if !found || !releasePattern.MatchString(prefix) || (stem != "" && prefix != stem) ||
			!slices.Contains(wanted, name) || files[name] != nil || f.Flags&1 != 0 {
			return nil, errors.New("unexpected candidate archive entry")
		}
		mode, max := os.FileMode(0644), uint64(1<<20)
		if slices.Contains(executables, name) {
			mode, max = 0755, entryLimit
		} else if name == installerName || name == cleanupName {
			mode = 0755
		}
		if f.Mode() != mode || f.UncompressedSize64 == 0 || f.UncompressedSize64 > max {
			return nil, errors.New("invalid archive file permissions or size")
		}
		total += f.UncompressedSize64
		stem, files[name] = prefix, f
	}
	if total > totalLimit {
		return nil, errors.New("candidate archive exceeds its size limit")
	}
	return files, nil
}

func readSmall(f *zip.File) ([]byte, error) {
	in, err := f.Open()
	if err != nil {
		return nil, err
	}
	defer in.Close()
	d, err := io.ReadAll(io.LimitReader(in, (1<<20)+1))
	if len(d) > 1<<20 {
		return nil, errors.New("archive entry exceeds its size limit")
	}
	return d, err
}

func readManifest(files map[string]*zip.File) (map[string]string, error) {
	d, err := readSmall(files[manifestName])
	if err != nil {
		return nil, err
	}
	hashes := map[string]string{}
	s := bufio.NewScanner(bytes.NewReader(d))
	for s.Scan() {
		h, name, ok := strings.Cut(s.Text(), "  ")
		if !ok || !hashPattern.MatchString(h) || name == manifestName || files[name] == nil || hashes[name] != "" {
			return nil, errors.New("candidate checksum manifest mismatch")
		}
		hashes[name] = h
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	if len(hashes) != len(files)-1 {
		return nil, errors.New("candidate checksum manifest is incomplete")
	}
	return hashes, nil
}

var bridgeBasePattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

func verifyRecord(data []byte, hashes map[string]string) error {
	r, err := decodeObject(bytes.NewReader(data), 1<<20)
	if err != nil {
		return err
	}
	exact := []string{"backend", "channel", "evidence", "executables", "required_tests", "schema", "source_sha256"}
	var schema int
	var backend, channel, hash string
	var required []string
	for _, field := range []struct {
		k string
		p any
	}{
		{"schema", &schema}, {"backend", &backend}, {"channel", &channel}, {"source_sha256", &hash}, {"required_tests", &required},
	} {
		if err := json.Unmarshal(r[field.k], field.p); err != nil {
			return err
		}
	}
	if schema == 2 {
		exact = append(exact, "source_revision")
		var rev string
		if err := json.Unmarshal(r["source_revision"], &rev); err != nil || !revisionPattern.MatchString(rev) {
			return errors.New("invalid source revision in build record")
		}
		if bridge, ok := r["bridge_base_revision"]; ok {
			var pinned string
			if json.Unmarshal(bridge, &pinned) != nil || !bridgeBasePattern.MatchString(pinned) {
				return errors.New("invalid reviewed connector base revision in build record")
			}
			exact = append(exact, "bridge_base_revision")
		}
		if launcher, ok := r["bridge_stock_launcher_sha256"]; ok {
			var pinned string
			if _, paired := r["bridge_base_revision"]; !paired || json.Unmarshal(launcher, &pinned) != nil || !hashPattern.MatchString(pinned) {
				return errors.New("invalid reviewed stock connector launcher in build record")
			}
			exact = append(exact, "bridge_stock_launcher_sha256")
		}
	}
	slices.Sort(exact)
	if !slices.Equal(sortedKeys(r), exact) || (schema != 1 && schema != 2) ||
		(schema == 1 && channel != "shadow-only") || (schema == 2 && channel != "go-only") ||
		backend != "go" || !hashPattern.MatchString(hash) || !slices.Equal(required, expectedChecks()) {
		return errors.New("candidate build record mismatch")
	}
	parseHashes := func(raw json.RawMessage) (map[string]string, error) {
		m, err := decodeObject(bytes.NewReader(raw), 1<<20)
		if err != nil {
			return nil, err
		}
		values := map[string]string{}
		for k, v := range m {
			var h string
			if json.Unmarshal(v, &h) != nil || !hashPattern.MatchString(h) {
				return nil, errors.New("invalid build record hash")
			}
			values[k] = h
		}
		return values, nil
	}
	evidence, err := parseHashes(r["evidence"])
	if err != nil || !slices.Equal(sortedKeys(evidence), []string{"bridge_build", "race_tests", "worker_build"}) {
		return errors.New("invalid build record evidence")
	}
	bins, err := parseHashes(r["executables"])
	want := map[string]string{}
	for _, name := range executables {
		want[name] = hashes[name]
	}
	if err != nil || !maps.Equal(bins, want) {
		return errors.New("invalid executable build record")
	}
	return nil
}

func verifyArchive(path string) error {
	z, err := zip.OpenReader(path)
	if err != nil {
		return err
	}
	defer z.Close()
	files, err := indexArchive(z)
	if err != nil {
		return err
	}
	hashes, err := readManifest(files)
	if err != nil {
		return err
	}
	for name, want := range hashes {
		in, err := files[name].Open()
		if err != nil {
			return err
		}
		actual, err := sum(io.LimitReader(in, int64(files[name].UncompressedSize64)+1))
		if err = errors.Join(err, in.Close()); err != nil {
			return err
		}
		if actual != want {
			return errors.New("candidate checksum mismatch")
		}
		if slices.Contains(executables, name) {
			in, err := files[name].Open()
			if err != nil {
				return err
			}
			ok := staticLinux(in, files[name].UncompressedSize64)
			in.Close()
			if !ok {
				return errors.New("candidate executable is not static Linux x86-64")
			}
		}
	}
	data, err := readSmall(files[recordName])
	if err != nil {
		return err
	}
	return verifyRecord(data, hashes)
}

func extractRecord(path, dest string) error {
	z, err := zip.OpenReader(path)
	if err != nil {
		return err
	}
	defer z.Close()
	files, err := indexArchive(z)
	if err != nil {
		return err
	}
	d, err := readSmall(files[recordName])
	if err != nil {
		return err
	}
	f, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(d)
	return errors.Join(err, f.Close())
}
