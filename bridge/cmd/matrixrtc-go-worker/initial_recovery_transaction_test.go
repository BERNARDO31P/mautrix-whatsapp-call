//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestBootstrapRecoveryTransactionKeepsSelectorLast(t *testing.T) {
	ctx := context.Background()
	state := filepath.Join(t.TempDir(), "go-state")
	if e := os.Mkdir(state, 0700); e != nil {
		t.Fatal(e)
	}
	const user = "@ghost:example.org"
	const device = "GO_NEW_ONLY"
	const selector = "m.secret_storage.default_key"
	const prefix = "/_matrix/client/v3/user/" + user + "/account_data/"
	const missing = `{"errcode":"M_NOT_FOUND"}`
	snapshot := []byte(`{"device_keys":{}}`)
	backedUp := false
	payloads := map[string][]byte{}
	var writes []string
	reply := func(code int, raw string) (*http.Response, error) {
		return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(raw))}, nil
	}
	rt := issueHTTP(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "Bearer synthetic-boot" || r.URL.Host != "example.org" ||
			r.URL.Scheme != "https" || r.URL.RawQuery != "" || r.GetBody != nil {
			t.Fatal("bootstrap escaped its lane")
		}
		switch r.URL.Path {
		case "/_matrix/client/v3/account/whoami":
			return reply(200, `{"user_id":"@ghost:example.org","device_id":"GO_NEW_ONLY"}`)
		case "/_matrix/client/v3/devices":
			return reply(200, `{"devices":[{"device_id":"GO_NEW_ONLY"}]}`)
		case "/_matrix/client/v3/keys/query":
			if r.Method != "POST" {
				t.Fatal("wrong key query method")
			}
			return reply(200, string(snapshot))
		case "/_matrix/client/v3/room_keys/version":
			if backedUp {
				return reply(200, `{"version":"new-backup"}`)
			}
			return reply(404, missing)
		}
		kind, ok := strings.CutPrefix(r.URL.Path, prefix)
		if !ok {
			t.Fatalf("unexpected bootstrap path: %s", r.URL.Path)
		}
		if r.Method == "GET" {
			if previous, ok := payloads[kind]; ok {
				return reply(200, string(previous))
			}
			return reply(404, missing)
		}
		if r.Method != "PUT" || payloads[kind] != nil {
			t.Fatalf("unexpected second mutation: %s %s", r.Method, kind)
		}
		b, e := io.ReadAll(r.Body)
		if e != nil {
			t.Fatal(e)
		}
		payloads[kind] = b
		writes = append(writes, kind)
		if len(writes) == 1 {
			return nil, errors.New("synthetic lost reply after committing")
		}
		return reply(200, "{}")
	})
	policy, err := focus.NewLocalPolicy("example.org")
	if err != nil {
		t.Fatal(err)
	}
	a, err := focus.NewAuthorization("https://example.org", "synthetic-boot", policy, rt)
	if err != nil {
		t.Fatal(err)
	}
	lane, err := a.OpenDeviceProvisioning(ctx, user, device, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	draft, err := initialKeyJournal(ctx, state, lane)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := openStateLease(state)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	if err = publishInitialRecovery(ctx, state, lane, lease, nil); err != nil || len(writes) != 4 || payloads[selector] != nil {
		t.Fatalf("recovery material staging: %v, writes %v", err, writes)
	}
	if err = publishInitialRecovery(ctx, state, lane, lease, nil); err != nil || len(writes) != 4 {
		t.Fatalf("lost reply resumed as a second write: %v, writes %v", err, writes)
	}
	account := crypto.NewOlmAccount()
	sign, curve, err := account.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	decode := func(s string) [32]byte {
		v, e := base64.RawStdEncoding.Strict().DecodeString(s)
		if e != nil || len(v) != 32 {
			t.Fatal("bad synthetic public key")
		}
		return [32]byte(v)
	}
	pin := prepared.Pin{User: user, Device: device, Signing: decode(sign.String()), Identity: decode(curve.String()), Master: decode(draft.Public[event.AccountDataCrossSigningMaster.Type])}
	if err = publishInitialRecovery(ctx, state, lane, lease, &pin); err == nil || len(writes) != 4 {
		t.Fatal("selector activated before root publication")
	}
	cross, err := draft.InitialSigningDocuments(lane.Identity(), pin, func(d mautrix.CrossSigningKeys) (string, error) { return account.SignJSON(d) })
	if err != nil {
		t.Fatal(err)
	}
	doc := map[string]any{"user_id": user, "device_id": device, "keys": map[string]string{"ed25519:" + device: sign.String(), "curve25519:" + device: curve.String()}, "algorithms": []id.Algorithm{id.AlgorithmOlmV1, id.AlgorithmMegolmV1}}
	sig, err := account.SignJSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	doc["signatures"] = signatures.NewSingleSignature(id.UserID(user), id.KeyAlgorithmEd25519, device, sig)
	snapshot, err = json.Marshal(map[string]any{
		"device_keys": map[string]any{user: map[string]any{device: doc}}, "master_keys": map[string]any{user: cross.Master},
		"self_signing_keys": map[string]any{user: cross.SelfSigning}, "user_signing_keys": map[string]any{user: cross.UserSigning},
	})
	if err != nil {
		t.Fatal(err)
	}
	backedUp = true
	if err = publishInitialRecovery(ctx, state, lane, lease, &pin); err == nil || len(writes) != 4 {
		t.Fatal("new backup did not block activation")
	}
	backedUp = false
	old := payloads["m.cross_signing.self_signing"]
	payloads["m.cross_signing.self_signing"] = []byte("{}")
	if err = publishInitialRecovery(ctx, state, lane, lease, &pin); err == nil || len(writes) != 4 {
		t.Fatal("changed recovery material was silently overwritten")
	}
	payloads["m.cross_signing.self_signing"] = old
	if err = publishInitialRecovery(ctx, state, lane, lease, &pin); err != nil || len(writes) != 5 || writes[4] != selector {
		t.Fatalf("selector should be last: %v, writes %v", err, writes)
	}
	if err = publishInitialRecovery(ctx, state, lane, lease, &pin); err != nil || len(writes) != 5 {
		t.Fatalf("second activation: %v", err)
	}
}
