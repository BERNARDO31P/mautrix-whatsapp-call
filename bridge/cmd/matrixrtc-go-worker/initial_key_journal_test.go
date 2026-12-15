//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
)

func TestInitialKeyJournalPersistsOneRootAndRefusesReplacement(t *testing.T) {
	ctx := context.Background()
	state := filepath.Join(t.TempDir(), "go-state")
	if err := os.Mkdir(state, 0700); err != nil {
		t.Fatal(err)
	}
	requests := 0
	transport := issueHTTP(func(r *http.Request) (*http.Response, error) {
		requests++
		if r.URL.Scheme != "https" || r.URL.Host != "example.org" || r.Header.Get("Authorization") != "Bearer synthetic-bootstrap" {
			t.Fatal("unexpected draft authentication")
		}
		body, status := `{"errcode":"M_NOT_FOUND"}`, 404
		switch r.URL.Path {
		case "/_matrix/client/v3/account/whoami":
			body, status = `{"user_id":"@ghost:example.org","device_id":"GOFIRST"}`, 200
		case "/_matrix/client/v3/devices":
			body, status = `{"devices":[{"device_id":"GOFIRST"}]}`, 200
		case "/_matrix/client/v3/keys/query":
			body, status = `{"device_keys":{},"failures":{}}`, 200
		}
		if r.Method != "GET" && (r.URL.Path != "/_matrix/client/v3/keys/query" || r.Method != "POST") {
			t.Fatal("draft attempted to mutate the homeserver")
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	policy, err := focus.NewLocalPolicy("example.org")
	if err != nil {
		t.Fatal(err)
	}
	auth, err := focus.NewAuthorization("https://example.org", "synthetic-bootstrap", policy, transport)
	if err != nil {
		t.Fatal(err)
	}
	lane, err := auth.OpenDeviceProvisioning(ctx, "@ghost:example.org", "GOFIRST", func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	first, err := initialKeyJournal(ctx, state, lane)
	if err != nil {
		t.Fatal(err)
	}
	at := requests
	next, err := initialKeyJournal(ctx, state, lane)
	if err != nil || requests != at || next.KeyID != first.KeyID || next.Recovery != first.Recovery {
		t.Fatal("reopening a draft generated a second key or contacted the homeserver")
	}
	who := lane.Identity()
	who.Device = "GOSECOND"
	never := func() (prepared.InitialKeyDraft, error) {
		t.Fatal("replaced or broken draft tried to generate new keys")
		return prepared.InitialKeyDraft{}, nil
	}
	if _, err := loadOrSaveInitialDraft(ctx, state, who, never); !errors.Is(err, errInitialKeyJournal) {
		t.Fatal("replacement device did not conflict with existing ghost draft")
	}
	folder := filepath.Join(state, "initial-ghost-keys")
	entries, err := os.ReadDir(folder)
	if err != nil || len(entries) != 1 {
		t.Fatal("expected a single private, user-scoped draft")
	}
	file := filepath.Join(folder, entries[0].Name())
	info, err := os.Stat(file)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("draft was not owner-only")
	}
	if err = os.WriteFile(file, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadOrSaveInitialDraft(ctx, state, lane.Identity(), never); !errors.Is(err, errInitialKeyJournal) {
		t.Fatal("partial record was interpreted as safe to regenerate")
	}
}
