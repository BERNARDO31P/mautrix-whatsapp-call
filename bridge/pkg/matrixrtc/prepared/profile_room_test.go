//go:build cgo && goolm

package prepared

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestGoProfileStickyRoomUsesFreshOlmOperationsAndExactCleanupGrant(t *testing.T) {
	f, p, _ := testedDeviceProfile(t)
	ctx := context.Background()
	pin := p.Pin()
	state := mautrix.NewMemoryStateStore().(crypto.StateStore)
	type receiver struct {
		account *crypto.OlmAccount
		curve   id.Curve25519
		proof   admission.DeviceProof
	}
	pub := func(s string) [32]byte {
		b, e := base64.RawStdEncoding.DecodeString(s)
		if e != nil || len(b) != 32 {
			t.Fatal("fixture public key unavailable")
		}
		return [32]byte(b)
	}
	newReceiver := func(user id.UserID, d id.DeviceID) receiver {
		t.Helper()
		other := crypto.NewOlmAccount()
		sign, curve, e := other.Internal.IdentityKeys()
		if e != nil {
			t.Fatal(e)
		}
		if e = other.Internal.GenOneTimeKeys(1); e != nil {
			t.Fatal(e)
		}
		keys, e := other.Internal.OneTimeKeys()
		if e != nil || len(keys) != 1 {
			t.Fatal("fixture did not have an independently held prekey")
		}
		var key id.Curve25519
		for _, k := range keys {
			key = k
		}
		if e = p.WithOlm(ctx, state, func(work context.Context, m *crypto.OlmMachine) error {
			a := m.GetAccount()
			enc, e := a.Internal.NewOutboundSession(curve, key)
			if e != nil {
				return e
			}
			if e = m.CryptoStore.PutDevice(work, user, &id.Device{UserID: user, DeviceID: d, SigningKey: sign, IdentityKey: curve, Trust: id.TrustStateVerified}); e != nil {
				return e
			}
			return m.CryptoStore.AddSession(work, curve, &crypto.OlmSession{Internal: enc})
		}); e != nil {
			t.Fatal(e)
		}
		return receiver{other, curve, admission.DeviceProof{
			User: user.String(), Device: d.String(), Confirmed: true, SigningKey: pub(sign.String()), IdentityKey: pub(curve.String()),
		}}
	}
	const childUser id.UserID = "@approved-child:matrix.example.invalid"
	const human id.DeviceID = "ALLOWED"
	const child id.DeviceID = "SECOND"
	receivers := map[id.UserID]receiver{
		fixtureOther: newReceiver(fixtureOther, human),
		childUser:    newReceiver(childUser, child),
	}
	member, e := NewStickyMemberID()
	if e != nil {
		t.Fatal(e)
	}
	sentRoomKey := make(map[id.UserID]int)
	decrypt := make(map[id.UserID]map[id.SessionID]olm.InboundGroupSession)
	for user := range receivers {
		decrypt[user] = make(map[id.SessionID]olm.InboundGroupSession)
	}
	allowChild := false
	var messages []string
	localCurve := id.Curve25519(base64.RawStdEncoding.EncodeToString(pin.Identity[:]))
	f.extraHTTP = func(req *http.Request) (*http.Response, error) {
		reply := func(b string) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(b))}, nil
		}
		if req.URL.Path == "/_matrix/client/versions" {
			return reply(`{"unstable_features":{"org.matrix.msc4354":true}}`)
		}
		if req.Method == http.MethodPut && strings.Contains(req.URL.Path, "/sendToDevice/m.room.encrypted/") {
			var envelope struct {
				Messages map[id.UserID]map[id.DeviceID]event.EncryptedEventContent `json:"messages"`
			}
			if json.NewDecoder(req.Body).Decode(&envelope) != nil || len(envelope.Messages) != 1 {
				t.Fatal("Olm must distribute to a sole exact recipient at a time")
			}
			var user id.UserID
			for k := range envelope.Messages {
				user = k
			}
			view, ok := receivers[user]
			if !ok || len(envelope.Messages[user]) != 1 {
				t.Fatal("Olm distributed to an unapproved recipient")
			}
			d := id.DeviceID(view.proof.Device)
			wire, ok := envelope.Messages[user][d]
			if !ok {
				t.Fatal("Olm distributed to an unapproved device")
			}
			b := wire.OlmCiphertext[view.curve]
			if user == childUser && !allowChild {
				return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader(`{"errcode":"M_FORBIDDEN","error":"intentional missing grant receipt"}`))}, nil
			}
			remote, e := view.account.Internal.NewInboundSessionFrom(&localCurve, b.Body)
			if e != nil {
				t.Fatal(e)
			}
			plain, e := remote.Decrypt(b.Body, b.Type)
			if e != nil {
				t.Fatal(e)
			}
			var contents struct {
				Type    string                    `json:"type"`
				Content event.RoomKeyEventContent `json:"content"`
			}
			if json.Unmarshal(plain, &contents) != nil || contents.Type != "m.room_key" || contents.Content.RoomID != fixtureRoom {
				t.Fatal("unscoped room key")
			}
			group, e := olm.NewInboundGroupSession([]byte(contents.Content.SessionKey))
			if e != nil {
				t.Fatal(e)
			}
			decrypt[user][group.ID()] = group
			sentRoomKey[user]++
			return reply("{}")
		}
		if req.Method == http.MethodPut && strings.Contains(req.URL.Path, "/send/m.room.encrypted/") {
			var wire event.EncryptedEventContent
			if json.NewDecoder(req.Body).Decode(&wire) != nil {
				t.Fatal("invalid encrypted sticky event")
			}
			group := decrypt[fixtureOther][wire.SessionID]
			if group == nil || (allowChild && decrypt[childUser][wire.SessionID] == nil) {
				t.Fatal("sticky publication used a session before everyone received it")
			}
			b, _, e := group.Decrypt(wire.MegolmCiphertext)
			var plain struct {
				Room    id.RoomID `json:"room_id"`
				Content struct {
					Key    string            `json:"msc4354_sticky_key"`
					Member map[string]string `json:"member"`
				} `json:"content"`
			}
			if e != nil || json.Unmarshal(b, &plain) != nil || plain.Room != fixtureRoom || plain.Content.Key != member || plain.Content.Member["id"] != member {
				t.Fatal("decrypt failed or cleanup targeted another membership")
			}
			messages = append(messages, plain.Content.Member["membership"])
			return reply(fmt.Sprintf(`{"event_id":"$validated-%d"}`, len(messages)))
		}
		t.Fatalf("unexpected authenticated profile room operation: %s %s", req.Method, req.URL.Path)
		return nil, nil
	}
	var live atomic.Bool
	live.Store(true)
	session, e := p.PrepareStickyRoom(ctx, state, StickyScope{
		Owner:       focus.Owner{Room: string(fixtureRoom), Slot: "m.call#room", User: pin.User, Device: pin.Device, Member: member},
		Transport:   focus.Target{Flow: focus.MSC4195, URL: "wss://matrix.example.invalid/livekit/sfu", ServerName: "matrix.example.invalid"},
		JoinCurrent: live.Load, CleanupCurrent: func() bool { return true },
	}, RoomRecipients{Room: fixtureRoom, Current: live.Load, Approved: []admission.DeviceProof{
		receivers[fixtureOther].proof,
	}})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = session.Member.Join(ctx); e != nil {
		t.Fatal(e)
	}
	if _, e = session.Member.Refresh(ctx); e != nil {
		t.Fatal(e)
	}
	previous := session.grant
	audience := RoomRecipients{Room: fixtureRoom, Current: live.Load, Approved: []admission.DeviceProof{receivers[fixtureOther].proof, receivers[childUser].proof}}
	if e = session.ReplaceAudienceAndRefresh(ctx, p, audience); e == nil {
		t.Fatal("incomplete key deliveries became publishable")
	}
	if session.grant != previous || previous.ConfirmedSession(ctx) == "" {
		t.Fatal("a failed expansion retired the original exact grant")
	}
	if _, e = session.Member.Refresh(ctx); e != nil {
		t.Fatal("original grant no longer refreshes after failed expansion:", e)
	}
	allowChild = true
	if e = session.ReplaceAudienceAndRefresh(ctx, p, audience); e != nil {
		t.Fatal("authorized expansion did not refresh the same member:", e)
	}
	if previous.ExpectedSession(true) != "" || session.grant == previous || session.grant.ConfirmedSession(ctx) == "" {
		t.Fatal("the previous signalling key remained active after expansion")
	}
	if e = previous.Retire(ctx); e != nil || session.grant.ConfirmedSession(ctx) == "" {
		t.Fatal("cleanup using the old exact grant touched the new one")
	}
	live.Store(false)
	if _, e = session.Member.Refresh(ctx); e == nil {
		t.Fatal("retired call refreshed membership")
	}
	if e = session.Close(ctx); e != nil {
		t.Fatalf("exact owner tombstone unavailable after normal call retirement: %v", e)
	}
	withdrawn := session.Member.withdrawal()
	if withdrawn == nil || withdrawn.local.fresh.id != "$validated-5" || len(withdrawn.local.old) != 4 ||
		withdrawn.local.owner.Member != member || withdrawn.local.owner.Device != pin.Device {
		t.Fatal("the real Megolm leave did not yield an exact locally acknowledged withdrawal")
	}
	if strings.Join(messages, ",") != "join,join,join,join,leave" || sentRoomKey[fixtureOther] != 3 || sentRoomKey[childUser] != 1 {
		t.Fatalf("unexpected key recipients or sticky lifetime: %v %v", messages, sentRoomKey)
	}
	if g, e := p.cfg.store().GetOutboundGroupSession(ctx, fixtureRoom); e != nil || g != nil {
		t.Fatal("closed profile membership leaked its outgoing room session grant")
	}
}
