//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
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
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
)

func TestAuthorizedRoomBackupReconcilesLostReplyWithoutAnotherWrite(t *testing.T) {
	ctx := context.Background()
	const user = "@ghost:example.org"
	const device = "GO"
	const room = "!rtc:example.org"
	journal := filepath.Join(t.TempDir(), "backup")
	if e := os.Mkdir(journal, 0700); e != nil {
		t.Fatal(e)
	}
	var header, stored []byte
	var sessionID string
	writes := 0
	current := true
	rt := issueHTTP(func(r *http.Request) (*http.Response, error) {
		reply := func(code int, b []byte) (*http.Response, error) {
			return &http.Response{StatusCode: code, Body: io.NopCloser(bytes.NewReader(b))}, nil
		}
		if r.URL.Host != "example.org" || r.URL.Scheme != "https" || r.Header.Get("Authorization") != "Bearer synthetic-backup-device" {
			t.Fatal("room backup escaped the verified account")
		}
		missing := []byte("{\"errcode\":\"M_NOT_FOUND\"}")
		switch r.URL.Path {
		case "/_matrix/client/v3/account/whoami":
			return reply(200, []byte("{\"user_id\":\"@ghost:example.org\",\"device_id\":\"GO\"}"))
		case "/_matrix/client/v3/devices":
			return reply(200, []byte("{\"devices\":[{\"device_id\":\"GO\"}]}"))
		case "/_matrix/client/v3/keys/query":
			return reply(200, []byte("{\"device_keys\":{}}"))
		case "/_matrix/client/v3/room_keys/version":
			if header == nil {
				return reply(404, missing)
			}
			return reply(200, header)
		}
		if strings.HasPrefix(r.URL.Path, "/_matrix/client/v3/user/@ghost:example.org/account_data/") {
			return reply(404, missing)
		}
		if r.URL.Path != "/_matrix/client/v3/room_keys/keys/"+room+"/"+sessionID ||
			r.URL.Query().Get("version") != "1" || len(r.URL.Query()) != 1 {
			t.Fatalf("unrelated encrypted session: %s", r.URL)
		}
		if r.Method == "GET" {
			if stored == nil {
				return reply(404, missing)
			}
			return reply(200, stored)
		}
		if r.Method != "PUT" || !current || writes != 0 || r.GetBody != nil {
			t.Fatal("unscoped or repeated room backup")
		}
		entries, e := os.ReadDir(journal)
		if e != nil || len(entries) != 1 {
			t.Fatal("PUT happened before the durable encrypted intent")
		}
		stored, e = io.ReadAll(r.Body)
		if e != nil {
			t.Fatal(e)
		}
		writes++
		return nil, errors.New("committed the ciphertext, lost HTTP response")
	})
	policy, e := focus.NewLocalPolicy("example.org")
	if e != nil {
		t.Fatal(e)
	}
	auth, e := focus.NewAuthorization("https://example.org", "synthetic-backup-device", policy, rt)
	if e != nil {
		t.Fatal(e)
	}
	lane, e := auth.OpenDeviceProvisioning(ctx, user, device, func() bool { return true })
	if e != nil {
		t.Fatal(e)
	}
	draft, e := prepared.PrepareInitialKeyDraft(ctx, lane)
	if e != nil {
		t.Fatal(e)
	}
	root, e := base64.RawStdEncoding.Strict().DecodeString(draft.Public[event.AccountDataCrossSigningMaster.Type])
	if e != nil {
		t.Fatal(e)
	}
	pin := prepared.Pin{User: user, Device: device, Master: [32]byte(root)}
	backup, e := draft.InitialBackupDocument(lane.Identity(), pin)
	if e != nil {
		t.Fatal(e)
	}
	header, e = json.Marshal(map[string]any{"algorithm": backup.Algorithm, "auth_data": backup.AuthData, "version": "1"})
	if e != nil {
		t.Fatal(e)
	}
	a := crypto.NewOlmAccount()
	sign, curve, e := a.Internal.IdentityKeys()
	if e != nil {
		t.Fatal(e)
	}
	out, e := crypto.NewOutboundGroupSession(room, nil, nil)
	if e != nil {
		t.Fatal(e)
	}
	noHistory := false
	in, e := crypto.NewInboundGroupSession(curve, sign, room, out.Internal.Key(), time.Hour, 30, &noHistory, false)
	if e != nil {
		t.Fatal(e)
	}
	sessionID = in.ID().String()
	grant := prepared.RoomBackupGrant{Owner: pin, Room: room, Session: in.ID(), Sender: curve, Signing: sign, Current: func() bool { return current }}
	authority, e := draft.AuthorizeRoomBackup(lane.Identity(), pin)
	if e != nil {
		t.Fatal(e)
	}
	call := func() error {
		return deliverScopedRoomBackup(ctx, journal, lane, authority, grant, in, func() bool { return current })
	}
	if e = call(); e != nil || writes != 1 {
		t.Fatalf("lost reply did not reconcile: %v", e)
	}
	if e = call(); e != nil || writes != 1 {
		t.Fatalf("current receipt was not reused: %v", e)
	}
	stored = nil
	if e = call(); e == nil || writes != 1 {
		t.Fatal("absence after intent permitted another upload")
	}
	current = false
	if e = call(); e == nil || writes != 1 {
		t.Fatal("retired room scope attempted more backup operations")
	}
}
