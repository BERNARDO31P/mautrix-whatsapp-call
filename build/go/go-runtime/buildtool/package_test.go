package main

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func testFile(t *testing.T, path string, data []byte) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Synthetic ELF metadata; never executed.
func fakeELF(kind uint32, arch uint16) []byte {
	h := make([]byte, 120)
	copy(h, []byte("\x7fELF\x02\x01\x01"))
	for offset, value := range map[int]uint16{16: 2, 18: arch, 54: 56, 56: 1} {
		binary.LittleEndian.PutUint16(h[offset:], value)
	}
	binary.LittleEndian.PutUint64(h[32:], 64)
	binary.LittleEndian.PutUint32(h[64:], kind)
	return h
}

type fixture struct {
	files                             map[string]string
	testLog, workerProof, bridgeProof string
}

func testFixture(t *testing.T) fixture {
	t.Helper()
	root := t.TempDir()
	f := fixture{files: map[string]string{}}
	for _, name := range releaseEntries() {
		if name == recordName || name == manifestName {
			continue
		}
		body := []byte("fixture\n")
		if slices.Contains(executables, name) {
			body = fakeELF(1, 62)
		}
		f.files[name] = testFile(t, filepath.Join(root, name), body)
	}
	f.testLog = testFile(t, filepath.Join(root, "tests.txt"), []byte(passEvidence(checks)))
	f.workerProof = testFile(t, filepath.Join(root, "worker.txt"), []byte("Go worker build and offline tests: PASS\n"))
	f.bridgeProof = testFile(t, filepath.Join(root, "bridge.txt"), []byte("Go connector build and version check: PASS\n"))
	return f
}

func passEvidence(required []string) string {
	var out strings.Builder
	for _, name := range required {
		fmt.Fprintf(&out, "--- PASS: %s (0.01s)\n", name)
	}
	return out.String()
}

func (f fixture) record(t *testing.T, rev string) map[string]any {
	t.Helper()
	r, err := buildRecord(f.files, strings.Repeat("a", 64), f.testLog, f.workerProof, f.bridgeProof, rev)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func releaseFile(t *testing.T) string {
	return filepath.Join(t.TempDir(), "mautrix-whatsapp-call-go-20261214-024400.zip")
}

func TestReleaseRequiresExactScopeAndFreshProof(t *testing.T) {
	f := testFixture(t)
	r := f.record(t, "")
	name := releaseFile(t)
	if err := createArchive(name, f.files, r); err != nil {
		t.Fatal(err)
	}
	if err := verifyArchive(name); err != nil {
		t.Fatal(err)
	}
	bad := rewriteArchive(t, name, func(z *zip.Writer, stem string) {
		row := &zip.FileHeader{Name: stem + "/../production-override.yml"}
		row.SetMode(0644)
		w, err := z.CreateHeader(row)
		if err != nil {
			t.Fatal(err)
		}
		io.WriteString(w, "unexpected")
	})
	if err := verifyArchive(bad); err == nil {
		t.Fatal("accepted unexpected archive entry")
	}
	testFile(t, f.testLog, []byte("--- PASS: unrelated (0.0s)\n"))
	if _, err := buildRecord(f.files, strings.Repeat("a", 64), f.testLog, f.workerProof, f.bridgeProof, ""); err == nil {
		t.Fatal("accepted missing suite")
	}
	testFile(t, f.testLog, []byte(passEvidence(checks)))
	for _, p := range []string{f.workerProof, f.bridgeProof} {
		if _, err := buildRecord(f.files, strings.Repeat("a", 64), f.testLog, p, p, ""); err == nil {
			t.Fatal("accepted reused proof")
		}
	}
}

func TestParityRequiresExactCountsAndRetainsPriorSchema(t *testing.T) {
	f := testFixture(t)
	r := f.record(t, "")
	if !slices.Equal(r["required_tests"].([]string), expectedChecks()) {
		t.Fatal("changed historical required record")
	}
	if err := verifyTests(f.testLog, parityChecks); err == nil || !strings.Contains(err.Error(), "TestPairStagesBothInterruptedTargets") {
		t.Fatal(err)
	}
	complete := passEvidence(checks) + passEvidence(parityChecks)
	testFile(t, f.testLog, []byte(complete))
	if err := verifyTests(f.testLog, parityChecks); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{passEvidence(parityChecks[:1]), "WARNING: DATA RACE\n", "FAIL\n", "--- FAIL: fixture (0.01s)\n"} {
		testFile(t, f.testLog, []byte(complete+bad))
		if err := verifyTests(f.testLog, parityChecks); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}

func TestReleaseRejectsDynamicWrongArchitectureAndOverflow(t *testing.T) {
	overflow := fakeELF(1, 62)
	binary.LittleEndian.PutUint64(overflow[32:], ^uint64(5))
	for _, body := range [][]byte{fakeELF(3, 62), fakeELF(1, 183), overflow} {
		f := testFixture(t)
		testFile(t, f.files[executables[0]], body)
		if err := createArchive(releaseFile(t), f.files, f.record(t, "")); err == nil || !strings.Contains(err.Error(), "not static Linux") {
			t.Fatal(err)
		}
	}
}

func TestReleaseRejectsChangedProofRecordAndValidatesRevision(t *testing.T) {
	f := testFixture(t)
	revision := strings.Repeat("b", 40)
	v2 := f.record(t, revision)
	name := releaseFile(t)
	if err := createArchive(name, f.files, v2); err != nil {
		t.Fatal(err)
	}
	evidence := filepath.Join(t.TempDir(), recordName)
	if err := extractRecord(name, evidence); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(evidence)
	if err != nil || !bytes.Contains(data, []byte(revision)) {
		t.Fatal(err)
	}
	if _, err := buildRecord(f.files, strings.Repeat("a", 64), f.testLog, f.workerProof, f.bridgeProof, "HEAD"); err == nil {
		t.Fatal("accepted invalid revision")
	}
	for field, value := range map[string]any{"channel": "production", "executables": map[string]string{"bridge": strings.Repeat("a", 64)}, "backend": "rust", "schema": 3} {
		bad := maps.Clone(v2)
		bad[field] = value
		if err := createArchive(releaseFile(t), f.files, bad); err == nil {
			t.Fatalf("accepted invalid %s", field)
		}
	}
	if _, err := decodeObject(strings.NewReader(`{"schema":1,"schema":2}`), 128); err == nil {
		t.Fatal("accepted duplicate JSON field")
	}
}

func rewriteArchive(t *testing.T, original string, extra func(*zip.Writer, string)) string {
	t.Helper()
	in, err := zip.OpenReader(original)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	target := releaseFile(t)
	out, err := os.Create(target)
	if err != nil {
		t.Fatal(err)
	}
	w := zip.NewWriter(out)
	for _, f := range in.File {
		if err := w.Copy(f); err != nil {
			t.Fatal(err)
		}
	}
	extra(w, strings.TrimSuffix(filepath.Base(original), ".zip"))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	return target
}

func TestSourceFingerprintKeepsComponentOrderAndRejectsLinks(t *testing.T) {
	root := t.TempDir()
	source, tools := filepath.Join(root, "source"), filepath.Join(root, "tools")
	testFile(t, filepath.Join(source, "codec", "stream.go"), []byte("child"))
	testFile(t, filepath.Join(source, "codec.go"), []byte("sibling"))
	files := []string{"dependencies", "go-runtime", "verify-go-worker.sh", "verify-go-connector.sh", "assemble-runtime.sh", "capture-source.sh"}
	for _, name := range files {
		testFile(t, filepath.Join(tools, name), []byte("fixture"))
	}
	// Construct the prior record order explicitly, independently of traversal.
	var want bytes.Buffer
	for _, entry := range []struct{ path, value string }{{"codec/stream.go", "child"}, {"codec.go", "sibling"}} {
		fmt.Fprintf(&want, "stage\x00%s\x00", entry.path)
		h := sha256.Sum256([]byte(entry.value))
		want.Write(h[:])
	}
	for _, name := range files {
		fmt.Fprintf(&want, "runtime\x00%s\x00", name)
		h := sha256.Sum256([]byte("fixture"))
		want.Write(h[:])
	}
	digest, err := sourceDigest(source, tools)
	if err != nil || digest != fmt.Sprintf("%x", sha256.Sum256(want.Bytes())) {
		t.Fatalf("source digest %s: %v", digest, err)
	}
	if err := os.Symlink("codec.go", filepath.Join(source, "link")); err != nil {
		t.Fatal(err)
	}
	if _, err := sourceDigest(source, tools); err == nil {
		t.Fatal("accepted source symlink")
	}
}

func TestReleaseSupportsPriorArchivesAndAuthenticatesScripts(t *testing.T) {
	f := testFixture(t)
	candidate := releaseFile(t)
	if err := createArchive(candidate, f.files, f.record(t, strings.Repeat("b", 40))); err != nil {
		t.Fatal(err)
	}
	source, err := zip.OpenReader(candidate)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	stem := strings.TrimSuffix(filepath.Base(candidate), ".zip")
	for _, tc := range []struct {
		remove []string
		tamper string
		accept bool
	}{
		{remove: []string{cleanupName, installerName}, accept: true},
		{remove: []string{cleanupName}, accept: true},
		{remove: []string{installerName}}, // never a published layout
		{tamper: installerName},
		{tamper: cleanupName},
	} {
		outName := releaseFile(t)
		out, err := os.Create(outName)
		if err != nil {
			t.Fatal(err)
		}
		z := zip.NewWriter(out)
		for _, f := range source.File {
			name := strings.TrimPrefix(f.Name, stem+"/")
			if slices.Contains(tc.remove, name) {
				continue
			}
			if name == tc.tamper {
				header := &zip.FileHeader{Name: f.Name, Method: zip.Deflate}
				header.SetMode(0755)
				w, err := z.CreateHeader(header)
				if err != nil {
					t.Fatal(err)
				}
				io.WriteString(w, "different script\n")
			} else if len(tc.remove) > 0 && name == manifestName {
				data, err := readSmall(f)
				if err != nil {
					t.Fatal(err)
				}
				header := &zip.FileHeader{Name: f.Name, Method: zip.Deflate}
				header.SetMode(0644)
				w, err := z.CreateHeader(header)
				if err != nil {
					t.Fatal(err)
				}
				for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
					_, entry, _ := strings.Cut(line, "  ")
					if !slices.Contains(tc.remove, entry) {
						fmt.Fprintln(w, line)
					}
				}
			} else if err := z.Copy(f); err != nil {
				t.Fatal(err)
			}
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		if err := out.Close(); err != nil {
			t.Fatal(err)
		}
		if err := verifyArchive(outName); (err == nil) != tc.accept {
			t.Fatalf("archive compatibility, case=%+v: %v", tc, err)
		}
	}
}
