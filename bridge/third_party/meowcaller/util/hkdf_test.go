package util

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

// TestHKDFSHA256RFC5869 is the KAT against the published RFC 5869 Appendix A
// HKDF-SHA256 vectors (Test Cases 1-3): extract-and-expand must reproduce the
// expected OKM byte-for-byte at the requested length.
func TestHKDFSHA256RFC5869(t *testing.T) {
	raw, err := os.ReadFile("testdata/rfc5869_hkdf_sha256.json")
	if err != nil {
		t.Fatalf("read rfc5869_hkdf_sha256.json: %v", err)
	}
	var recs []struct {
		Name string `json:"name"`
		IKM  string `json:"ikm"`
		Salt string `json:"salt"`
		Info string `json:"info"`
		L    int    `json:"l"`
		OKM  string `json:"okm"`
	}
	if err := json.Unmarshal(raw, &recs); err != nil {
		t.Fatalf("parse rfc5869_hkdf_sha256.json: %v", err)
	}
	if len(recs) != 3 {
		t.Fatalf("expected three RFC 5869 SHA-256 vectors, got %d", len(recs))
	}
	seen := make(map[string]bool, len(recs))

	for _, rec := range recs {
		if rec.Name == "" || seen[rec.Name] {
			t.Fatalf("missing or duplicate vector name: %q", rec.Name)
		}
		seen[rec.Name] = true
		ikm := mustHex(t, rec.IKM)
		salt := mustHex(t, rec.Salt)
		info := mustHex(t, rec.Info)
		want := mustHex(t, rec.OKM)
		if rec.L <= 0 || len(want) != rec.L {
			t.Fatalf("%s: invalid expected output length %d for L=%d", rec.Name, len(want), rec.L)
		}

		got, err := HKDFSHA256(salt, ikm, info, rec.L)
		if err != nil {
			t.Errorf("%s: HKDFSHA256: %v", rec.Name, err)
			continue
		}
		if len(got) != rec.L {
			t.Errorf("%s: length = %d, want %d", rec.Name, len(got), rec.L)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s: okm = %x, want %x", rec.Name, got, want)
		}
	}
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return b
}
