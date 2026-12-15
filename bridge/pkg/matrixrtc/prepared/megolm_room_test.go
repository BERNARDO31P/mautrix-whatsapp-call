package prepared

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestApprovedOlmRecipientDecryptsTheActualSubsequentStickyJoin(t *testing.T) {
	ctx := context.Background()
	account, own, verified := exampleAccount(t)
	remote := crypto.NewOlmAccount()
	signing, curve, err := remote.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	_, ownCurve, err := account.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	if err = remote.Internal.GenOneTimeKeys(1); err != nil {
		t.Fatal(err)
	}
	oneTime, err := remote.Internal.OneTimeKeys()
	if err != nil || len(oneTime) != 1 {
		t.Fatal("missing fixture one time key")
	}
	var otk id.Curve25519
	for _, key := range oneTime {
		otk = key
	}
	senderSession, err := account.Internal.NewOutboundSession(curve, otk)
	if err != nil {
		t.Fatal(err)
	}
	store := crypto.NewMemoryStore(nil)
	if err = store.PutAccount(ctx, account); err != nil {
		t.Fatal(err)
	}
	const device id.DeviceID = "READER"
	if err = store.PutDevice(ctx, fixtureOther, &id.Device{UserID: fixtureOther, DeviceID: device, SigningKey: signing, IdentityKey: curve, Trust: id.TrustStateVerified}); err != nil {
		t.Fatal(err)
	}
	if err = store.AddSession(ctx, curve, &crypto.OlmSession{Internal: senderSession}); err != nil {
		t.Fatal(err)
	}
	client, err := mautrix.NewClient("https://matrix.example.invalid", id.UserID(own.User), "synthetic-device")
	if err != nil {
		t.Fatal(err)
	}
	client.DeviceID = id.DeviceID(own.Device)
	policy, err := focus.NewLocalPolicy("matrix.example.invalid")
	if err != nil {
		t.Fatal(err)
	}
	var remoteMegolm olm.InboundGroupSession
	var content struct {
		Room    id.RoomID      `json:"room_id"`
		Type    string         `json:"type"`
		Content map[string]any `json:"content"`
	}
	request := 0
	auth, err := focus.NewAuthorization(client.HomeserverURL.String(), client.AccessToken, policy, networkStub(func(req *http.Request) (*http.Response, error) {
		reply := func(b string) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(b))}, nil
		}
		switch req.URL.Path {
		case "/_matrix/client/v3/account/whoami":
			return reply(fmt.Sprintf(`{"user_id":%q,"device_id":%q}`, own.User, own.Device))
		case "/_matrix/client/v3/keys/query":
			return reply(`{"device_keys":{}}`)
		case "/_matrix/client/versions":
			return reply(`{"unstable_features":{"org.matrix.msc4354":true}}`)
		}
		if strings.Contains(req.URL.Path, "/sendToDevice/m.room.encrypted/") {
			var body struct {
				Messages map[id.UserID]map[id.DeviceID]event.EncryptedEventContent `json:"messages"`
			}
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil || len(body.Messages) != 1 || len(body.Messages[fixtureOther]) != 1 {
				t.Fatal("unexpected room key recipients")
			}
			wire := body.Messages[fixtureOther][device]
			cipher := wire.OlmCiphertext[curve]
			remoteOlm, err := remote.Internal.NewInboundSessionFrom(&ownCurve, cipher.Body)
			if err != nil {
				t.Fatal(err)
			}
			plain, err := remoteOlm.Decrypt(cipher.Body, cipher.Type)
			var key struct {
				Type    string                    `json:"type"`
				Sender  id.UserID                 `json:"sender"`
				Content event.RoomKeyEventContent `json:"content"`
			}
			if err != nil || json.Unmarshal(plain, &key) != nil || key.Type != "m.room_key" || key.Sender != id.UserID(own.User) || key.Content.RoomID != fixtureRoom {
				t.Fatal("incorrect encrypted room key wire")
			}
			remoteMegolm, err = olm.NewInboundGroupSession([]byte(key.Content.SessionKey))
			if err != nil {
				t.Fatal(err)
			}
			request++
			return reply("{}")
		}
		if strings.Contains(req.URL.Path, "/send/m.room.encrypted/") {
			var wire event.EncryptedEventContent
			if remoteMegolm == nil || json.NewDecoder(req.Body).Decode(&wire) != nil || wire.SessionID != remoteMegolm.ID() {
				t.Fatal("membership was sent before authorized key delivery")
			}
			plain, _, err := remoteMegolm.Decrypt(wire.MegolmCiphertext)
			if err != nil || json.Unmarshal(plain, &content) != nil || content.Room != fixtureRoom {
				t.Fatal("approved peer could not decrypt the actual membership")
			}
			return reply(`{"event_id":"$encrypted-join"}`)
		}
		t.Fatalf("unexpected endpoints for scoped room key and membership: %s", req.URL.Path)
		return nil, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	machine, err := LoadVerified(ctx, client, auth, store, mautrix.NewMemoryStateStore().(crypto.StateStore), fixtureLease(true), own, verified)
	if err != nil {
		t.Fatal(err)
	}
	defer machine.Destroy()
	rawKey := func(v string) [32]byte {
		raw, err := base64.RawStdEncoding.DecodeString(v)
		if err != nil || len(raw) != 32 {
			t.Fatal("fixture key invalid")
		}
		return [32]byte(raw)
	}
	proof := admission.DeviceProof{User: string(fixtureOther), Device: string(device), SigningKey: rawKey(signing.String()), IdentityKey: rawKey(curve.String()), Confirmed: true}
	var backed RoomBackupGrant
	var backupCalls int
	room := RoomRecipients{Room: fixtureRoom, Approved: []admission.DeviceProof{proof}, Current: func() bool { return true },
		backup: func(g RoomBackupGrant, session *crypto.InboundGroupSession) {
			if session == nil || request != 1 || !g.Current() || session.ID() != g.Session ||
				session.RoomID != fixtureRoom || g.Owner != own {
				t.Fatal("backup escaped the committed, authorized signalling grant")
			}
			backed = g
			backupCalls++
		}}
	grant, err := PrepareMegolmRoom(ctx, machine, auth, fixtureLease(true), own, room)
	if err != nil || grant.ConfirmedSession(ctx) == "" || request != 1 || backupCalls != 1 {
		t.Fatalf("scoped room grant failed: %v", err)
	}
	member, err := NewStickyMemberID()
	if err != nil {
		t.Fatal(err)
	}
	sender, err := NewStickyMembership(ctx, machine, auth, fixtureLease(true), own, StickyScope{
		Owner:       focus.Owner{Room: string(fixtureRoom), Slot: "m.call#room", User: own.User, Device: own.Device, Member: member},
		Transport:   focus.Target{Flow: focus.MSC4195, URL: "wss://matrix.example.invalid/livekit/sfu", ServerName: "matrix.example.invalid"},
		JoinCurrent: room.Current, CleanupCurrent: room.Current, ConfirmedMegolmSession: func() id.SessionID { return grant.ConfirmedSession(ctx) },
	})
	if err != nil {
		t.Fatal(err)
	}
	id, err := sender.Join(ctx)
	if err != nil || id != "$encrypted-join" || content.Content["msc4354_sticky_key"] != member {
		t.Fatalf("actual protected join did not follow shared session: %v", err)
	}

	if err = grant.Retire(ctx); err != nil || grant.ConfirmedSession(ctx) != "" || backed.Current() {
		t.Fatal("retired room session remained active")
	}
}

func TestRetiredGroupRekeyCanDropRecipientsButNotRebindTheHuman(t *testing.T) {
	f := func(user string, k byte) admission.DeviceProof {
		return admission.DeviceProof{User: user, Device: "pinned", Confirmed: true, SigningKey: [32]byte{k}, IdentityKey: [32]byte{k + 1}}
	}
	h, a, b := f("human", 1), f("child-a", 3), f("child-b", 5)
	previous := []admission.DeviceProof{h, a, b}
	if !permitsAudienceChange(previous, []admission.DeviceProof{a, h}, &h) {
		t.Fatal("exact remaining subset was refused")
	}
	changed := h
	changed.IdentityKey[0]++
	for _, row := range [][]admission.DeviceProof{{a, b}, {a, changed}, {a, h, f("unknown", 7)}} {
		if permitsAudienceChange(previous, row, &h) {
			t.Fatal("recipient expansion or human key change accepted after group retirement")
		}
	}
}

func TestNewPublisherRekeyRequiresEveryPreviousChildCertificate(t *testing.T) {
	h := admission.DeviceProof{User: "human", Device: "H", Confirmed: true}
	a := admission.DeviceProof{User: "old-a", Device: "A", Confirmed: true}
	b := admission.DeviceProof{User: "old-b", Device: "B", Confirmed: true}
	fresh := admission.DeviceProof{User: "new", Device: "N", Confirmed: true}
	previous, next := []admission.DeviceProof{h, a, b}, []admission.DeviceProof{h, fresh}
	if permitsCertifiedAudienceChange(previous, next, &h, map[string]string{a.User: a.Device}) {
		t.Fatal("exact proof of only one publisher allowed an audience expansion")
	}
	retired := map[string]string{a.User: a.Device, b.User: b.Device}
	if !permitsCertifiedAudienceChange(previous, next, &h, retired) {
		t.Fatal("complete prior publisher certificates did not authorize the transition")
	}
	replaced := a
	replaced.Device = "changed"
	if permitsCertifiedAudienceChange(previous, []admission.DeviceProof{h, replaced}, &h, retired) {
		t.Fatal("a previous publisher silently adopted a different Matrix device")
	}
}

func TestInitialGroupSelectionExcludesTheCalleesOtherApprovedDevices(t *testing.T) {
	human := admission.DeviceProof{User: "human", Device: "picked", Confirmed: true}
	sibling := admission.DeviceProof{User: "human", Device: "another", Confirmed: true}
	ghost := admission.DeviceProof{User: "publisher", Device: "prepared", Confirmed: true}
	plan := RoomRecipients{selectApprovedHuman: &human}
	if !permitsRoomAudienceChange([]admission.DeviceProof{human, sibling}, []admission.DeviceProof{human, ghost}, plan) {
		t.Fatal("did not narrow invitation audience to the exact accepting device")
	}
	for _, next := range [][]admission.DeviceProof{{sibling, ghost}, {human, sibling, ghost}, {human}} {
		if permitsRoomAudienceChange([]admission.DeviceProof{human, sibling}, next, plan) {
			t.Fatal("early invitation recipients leaked into group signalling")
		}
	}
}
