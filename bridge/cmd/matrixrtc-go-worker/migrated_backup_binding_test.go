//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"maunium.net/go/mautrix/crypto/ssss"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestMigratedBackupBindingRefusesMissingAndChangedNativeRecovery(t *testing.T) {
	ctx := context.Background()
	const user = "@ghost:example.org"
	const device = "GO"
	dir := filepath.Join(t.TempDir(), "device")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	who := focus.DeviceInboxIdentity{Homeserver: "https://example.org", User: user, Device: device}
	pin := prepared.Pin{User: user, Device: device, Master: [32]byte{1}, Identity: [32]byte{2}, Signing: [32]byte{3}}
	k, e := ssss.NewKey("")
	if e != nil {
		t.Fatal(e)
	}
	defer clear(k.Key)
	private, e := ecdh.X25519().GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	pub := base64.RawStdEncoding.EncodeToString(private.PublicKey().Bytes())
	meta, e := json.Marshal(k.Metadata)
	if e != nil {
		t.Fatal(e)
	}
	secret, e := json.Marshal(ssss.EncryptedAccountDataEventContent{Encrypted: map[string]ssss.EncryptedKeyData{k.ID: k.Encrypt(event.AccountDataMegolmBackupKey.Type, private.Bytes())}})
	if e != nil {
		t.Fatal(e)
	}
	descriptor := func(version string) []byte {
		b, e := json.Marshal(map[string]any{"version": version, "algorithm": id.KeyBackupAlgorithmMegolmBackupV1, "auth_data": map[string]string{"public_key": pub}})
		if e != nil {
			t.Fatal(e)
		}
		return b
	}
	visible := descriptor("old")
	authority, e := prepared.ImportExistingBackupAuthority(who, pin, k.ID, meta, secret, prepared.RecoveryCredential{Kind: prepared.RecoveryKey, Secret: k.RecoveryKey()}, visible)
	if e != nil {
		t.Fatal(e)
	}
	binding, e := authority.RecoveredBinding(who)
	if e != nil {
		t.Fatal(e)
	}
	checks := 0
	transport := issueHTTP(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "example.org" || r.URL.Scheme != "https" || r.Method != "GET" || r.Header.Get("Authorization") != "Bearer go-only-token" {
			t.Fatal("migration backup verification attempted an unscoped request or mutation")
		}
		reply := func(code int, b []byte) (*http.Response, error) {
			return &http.Response{StatusCode: code, Body: io.NopCloser(bytes.NewReader(b))}, nil
		}
		switch r.URL.Path {
		case "/_matrix/client/v3/account/whoami":
			return reply(200, []byte("{\"user_id\":\"@ghost:example.org\",\"device_id\":\"GO\"}"))
		case "/_matrix/client/v3/room_keys/version":
			checks++
			if visible != nil {
				return reply(200, visible)
			}
			return reply(404, []byte("{\"errcode\":\"M_NOT_FOUND\"}"))
		default:
			t.Fatal("unexpected migration operation")
			return nil, nil
		}
	})
	policy, e := focus.NewLocalPolicy("example.org")
	if e != nil {
		t.Fatal(e)
	}
	auth, e := focus.NewAuthorization(who.Homeserver, "go-only-token", policy, transport)
	if e != nil {
		t.Fatal(e)
	}
	lane, e := auth.OpenDeviceProvisioning(ctx, user, device, func() bool { return true })
	if e != nil {
		t.Fatal(e)
	}
	if _, _, e = migratedBackupBinding(ctx, dir, lane, pin); e == nil || checks != 0 {
		t.Fatal("missing local backup proof was bypassed")
	}
	write := func(r migrationBackupRecord) {
		t.Helper()
		b, e := json.Marshal(r)
		if e != nil || os.WriteFile(filepath.Join(dir, "verified-backup.json"), b, 0600) != nil {
			t.Fatal("could not store fixture proof")
		}
	}
	record := migrationBackupRecord{Version: 1, Home: who.Homeserver, Owner: pin, Binding: &binding}
	write(record)
	if _, present, e := migratedBackupBinding(ctx, dir, lane, pin); e != nil || !present {
		t.Fatalf("original verified backup was not kept: %v", e)
	}
	visible = descriptor("new")
	if _, _, e = migratedBackupBinding(ctx, dir, lane, pin); e == nil {
		t.Fatal("redirected the migrated profile to a new backup version")
	}
	record.Absent = true
	record.Binding = nil
	write(record)
	if _, _, e = migratedBackupBinding(ctx, dir, lane, pin); e == nil {
		t.Fatal("past absence was used despite a current backup")
	}
	visible = nil
	if _, present, e := migratedBackupBinding(ctx, dir, lane, pin); e != nil || present {
		t.Fatal("definitive disabled/absent backup was not respected")
	}
}
