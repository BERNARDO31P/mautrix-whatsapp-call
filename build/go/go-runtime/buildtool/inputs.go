package main

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

func sourceDigest(source, tools string) (string, error) {
	h := sha256.New()
	for _, group := range []struct {
		root, label string
		prefixes    []string
	}{
		{source, "stage", []string{"."}},
		{tools, "runtime", []string{"dependencies", "go-runtime", "verify-go-worker.sh", "verify-go-connector.sh", "assemble-runtime.sh", "capture-source.sh"}},
	} {
		for _, prefix := range group.prefixes {
			var files []string
			err := filepath.WalkDir(filepath.Join(group.root, prefix), func(path string, entry fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if entry.Name() == ".git" || entry.Name() == "__pycache__" {
					if entry.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				if entry.IsDir() {
					return nil
				}
				info, err := entry.Info()
				if err != nil {
					return err
				}
				if !info.Mode().IsRegular() {
					return fmt.Errorf("unexpected nonregular source: %s", path)
				}
				files = append(files, path)
				return nil
			})
			if err != nil {
				return "", err
			}
			// WalkDir orders each path component, as the original verifier did.
			for _, file := range files {
				relative, err := filepath.Rel(group.root, file)
				if err != nil {
					return "", err
				}
				in, err := os.Open(file)
				if err != nil {
					return "", err
				}
				finger := sha256.New()
				_, readErr := io.Copy(finger, in)
				if err := errors.Join(readErr, in.Close()); err != nil {
					return "", err
				}
				fmt.Fprintf(h, "%s\x00%s\x00", group.label, filepath.ToSlash(relative))
				h.Write(finger.Sum(nil))
			}
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

const (
	livekitModule = "github.com/livekit/server-sdk-go/v2@v2.20.1/"
	livekitSum    = "h1:JqpwZ5wWEHvmamwxQ9Geau34+LfR/oiQDBpfP6+pKd8="
)

func livekitMetadata(input io.Reader, wantPath string) (string, error) {
	m, err := decodeObject(input, 1<<20)
	if err != nil {
		return "", err
	}
	if wantPath == "" {
		var sum, zipPath, reportedErr string
		if err := json.Unmarshal(m["Sum"], &sum); err != nil {
			return "", err
		}
		if err := json.Unmarshal(m["Zip"], &zipPath); err != nil {
			return "", err
		}
		if raw, present := m["Error"]; present {
			if err := json.Unmarshal(raw, &reportedErr); err != nil {
				return "", err
			}
		}
		if sum != livekitSum || !filepath.IsAbs(zipPath) || reportedErr != "" ||
			strings.ContainsAny(zipPath, "\x00\n\r") {
			return "", errors.New("verified LiveKit module archive is unavailable")
		}
		return zipPath, nil
	}
	var version string
	if err := json.Unmarshal(m["Version"], &version); err != nil {
		return "", err
	}
	replace, err := decodeObject(bytes.NewReader(m["Replace"]), 1<<20)
	if err != nil {
		return "", err
	}
	var dir string
	if err := json.Unmarshal(replace["Dir"], &dir); err != nil {
		return "", err
	}
	if version != "v2.20.1" || !filepath.IsAbs(dir) {
		return "", errors.New("wrong LiveKit module replacement")
	}
	actual, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	wanted, err := filepath.EvalSymlinks(wantPath)
	if err != nil {
		return "", err
	}
	if actual != wanted {
		return "", errors.New("wrong LiveKit module replacement")
	}
	return "", nil
}

func absent(path string) error {
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		if err == nil {
			return fmt.Errorf("destination already exists: %s", path)
		}
		return err
	}
	return nil
}

func materializeLivekit(archive, output string) error {
	if err := absent(output); err != nil {
		return err
	}
	z, err := zip.OpenReader(archive)
	if err != nil {
		return err
	}
	defer z.Close()
	if len(z.File) == 0 || len(z.File) > 1024 {
		return errors.New("unexpected LiveKit archive member count")
	}
	const limit = 12 << 20
	var total uint64
	files := map[string]*zip.File{}
	folded := map[string]bool{}
	for _, member := range z.File {
		path, ok := strings.CutPrefix(member.Name, livekitModule)
		if !ok || !fs.ValidPath(path) || path == "." || !member.Mode().IsRegular() ||
			member.Flags&1 != 0 || strings.ContainsAny(path, "\\\x00\n\r") {
			return errors.New("unexpected LiveKit archive path")
		}
		for _, r := range path {
			if r < 32 || r > 126 {
				return errors.New("unexpected LiveKit path encoding")
			}
		}
		lower := strings.ToLower(path)
		if folded[lower] || member.UncompressedSize64 > limit-total {
			return errors.New("invalid LiveKit archive size or duplicate path")
		}
		total += member.UncompressedSize64
		folded[lower], files[member.Name] = true, member
	}
	if files[livekitModule+"go.mod"] == nil || files[livekitModule+"LICENSE"] == nil {
		return errors.New("missing LiveKit source metadata")
	}
	stage, err := os.MkdirTemp(filepath.Dir(output), ".livekit-module.")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	tree := filepath.Join(stage, "source")
	if err := os.Mkdir(tree, 0700); err != nil {
		return err
	}
	summary := sha256.New()
	for _, name := range sortedKeys(files) {
		member := files[name]
		dest := filepath.Join(tree, filepath.FromSlash(strings.TrimPrefix(name, livekitModule)))
		if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
			return err
		}
		in, err := member.Open()
		if err != nil {
			return err
		}
		out, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			in.Close()
			return err
		}
		h := sha256.New()
		n, copyErr := io.Copy(io.MultiWriter(out, h), io.LimitReader(in, int64(member.UncompressedSize64)+1))
		if err := errors.Join(copyErr, in.Close(), out.Close()); err != nil {
			return err
		}
		if n != int64(member.UncompressedSize64) {
			return errors.New("LiveKit archive member size mismatch")
		}
		fmt.Fprintf(summary, "%x  %s\n", h.Sum(nil), name)
	}
	if "h1:"+base64.StdEncoding.EncodeToString(summary.Sum(nil)) != livekitSum {
		return errors.New("LiveKit archive does not match the reviewed Go sum")
	}
	if err := absent(output); err != nil {
		return err
	}
	return os.Rename(tree, output)
}
