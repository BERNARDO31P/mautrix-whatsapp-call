//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

func TestInitialKeyWriteCannotRetryAfterAnAmbiguousResult(t *testing.T) {
	for _, kind := range []string{"accepted", "ambiguous", "foreign", "changed-during-prepare", "revoked"} {
		t.Run(kind, func(t *testing.T) {
			who := focus.DeviceInboxIdentity{Homeserver: "https://example.org", User: "@ghost:example.org", Device: "GO"}
			folder := filepath.Join(t.TempDir(), "journal")
			if err := os.Mkdir(folder, 0700); err != nil {
				t.Fatal(err)
			}
			calls, reads := 0, 0
			active := true
			observed := initialKeyMissing
			payload := []byte(`{"device_keys":"synthetic only"}`)
			observe := func(context.Context) (initialKeyObservation, error) {
				reads++
				if kind == "foreign" || kind == "changed-during-prepare" && reads >= 2 {
					return initialKeyUncertain, nil
				}
				return observed, nil
			}
			send := func(_ context.Context, p []byte) error {
				calls++
				if file, e := os.Stat(filepath.Join(folder, "device-keys.intent")); e != nil || file.Mode().Perm() != 0600 {
					t.Fatal("send happened without the durable, private intent")
				}
				if string(p) != string(payload) {
					t.Fatal("send mutated the request")
				}
				switch kind {
				case "accepted":
					observed = initialKeyExact
				case "revoked":
					active = false
					observed = initialKeyExact
				}
				return errors.New("synthetic lost reply")
			}
			run := func(p []byte) error {
				return guardedInitialKeyWrite(context.Background(), folder, who, "device-keys", p, observe, send, func() bool { return active })
			}
			err := run(payload)
			wantCalls := 1
			if kind == "foreign" || kind == "changed-during-prepare" {
				wantCalls = 0
			}
			if (err == nil) != (kind == "accepted") || calls != wantCalls {
				t.Fatalf("unexpected result %v, %d sends", err, calls)
			}
			if err = run(payload); (err == nil) != (kind == "accepted") || calls != wantCalls {
				t.Fatalf("reopen repeated the send or lost exact reconciliation: %v, %d sends", err, calls)
			}
			if err = run([]byte(`{"changed":"synthetic"}`)); err == nil || calls != wantCalls {
				t.Fatal("a different payload used the prior intent")
			}
		})
	}
}
