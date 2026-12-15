//go:build cgo && goolm

package prepared

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/leave"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestOwnedLegacyProfileJoinsOnlyAfterLeaveArmAndClearsAfterCallEnds(t *testing.T) {
	f, p, root := testedDeviceProfile(t)
	ctx := context.Background()
	pin := p.Pin()
	dir := filepath.Join(root, "legacy")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	j, e := leave.Open(dir, p.Live)
	if e != nil {
		t.Fatal(e)
	}
	defer j.Close()
	own := leave.Owner{Room: string(fixtureRoom), Slot: "m.call#room", User: pin.User, Device: pin.Device, Member: pin.User + ":" + pin.Device}
	state := mautrix.NewMemoryStateStore().(crypto.StateStore)
	other := crypto.NewOlmAccount()
	sign, curve, e := other.Internal.IdentityKeys()
	if e != nil || other.Internal.GenOneTimeKeys(1) != nil {
		t.Fatal(e)
	}
	one, e := other.Internal.OneTimeKeys()
	if e != nil || len(one) != 1 {
		t.Fatal(e)
	}
	var prekey id.Curve25519
	for _, k := range one {
		prekey = k
	}
	const receiver id.DeviceID = "LEGACY-INVITED"
	if e = p.WithOlm(ctx, state, func(work context.Context, m *crypto.OlmMachine) error {
		s, e := m.GetAccount().Internal.NewOutboundSession(curve, prekey)
		if e != nil {
			return e
		}
		if e = m.CryptoStore.PutDevice(work, fixtureOther, &id.Device{UserID: fixtureOther, DeviceID: receiver, IdentityKey: curve, SigningKey: sign, Trust: id.TrustStateVerified}); e != nil {
			return e
		}
		return m.CryptoStore.AddSession(work, curve, &crypto.OlmSession{Internal: s})
	}); e != nil {
		t.Fatal(e)
	}
	toPublic := func(s string) [32]byte {
		b, e := base64.RawStdEncoding.DecodeString(s)
		if e != nil || len(b) != 32 {
			t.Fatal(e)
		}
		return [32]byte(b)
	}
	localCurve := id.Curve25519(base64.RawStdEncoding.EncodeToString(pin.Identity[:]))
	var otherMegolm olm.InboundGroupSession
	notices := 0
	var body json.RawMessage
	var stateID string
	armed, withdrawn, cancelled := 0, 0, 0
	f.extraHTTP = func(req *http.Request) (*http.Response, error) {
		reply := func(s string) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(s))}, nil
		}
		switch {
		case req.URL.Path == "/_matrix/client/versions":
			return reply(`{"unstable_features":{"org.matrix.msc4354":true}}`)
		case req.Method == "PUT" && strings.Contains(req.URL.Path, "/sendToDevice/m.room.encrypted/"):
			var wire struct {
				Messages map[id.UserID]map[id.DeviceID]event.EncryptedEventContent `json:"messages"`
			}
			if json.NewDecoder(req.Body).Decode(&wire) != nil || len(wire.Messages) != 1 || len(wire.Messages[fixtureOther]) != 1 {
				t.Fatal("legacy ring key escaped the exact verified device")
			}
			key := wire.Messages[fixtureOther][receiver].OlmCiphertext[curve]
			s, e := other.Internal.NewInboundSessionFrom(&localCurve, key.Body)
			if e != nil {
				t.Fatal(e)
			}
			raw, e := s.Decrypt(key.Body, key.Type)
			var share struct {
				Type    string                    `json:"type"`
				Content event.RoomKeyEventContent `json:"content"`
			}
			if e != nil || json.Unmarshal(raw, &share) != nil || share.Type != "m.room_key" || share.Content.RoomID != fixtureRoom {
				t.Fatal("invalid exact room session", e)
			}
			otherMegolm, e = olm.NewInboundGroupSession([]byte(share.Content.SessionKey))
			if e != nil {
				t.Fatal(e)
			}
			return reply("{}")
		case req.Method == "PUT" && strings.Contains(req.URL.Path, "/send/m.room.encrypted/"):
			var wire event.EncryptedEventContent
			if req.URL.Query().Get("org.matrix.msc4354.sticky_duration_ms") != "180000" || otherMegolm == nil ||
				json.NewDecoder(req.Body).Decode(&wire) != nil || wire.SessionID != otherMegolm.ID() {
				t.Fatal("legacy notice not sent as exact encrypted sticky notification")
			}
			raw, _, e := otherMegolm.Decrypt(wire.MegolmCiphertext)
			var plaintext struct {
				Kind    string `json:"type"`
				Content struct {
					Kind     string `json:"notification_type"`
					Slot     string `json:"slot_id"`
					Relation struct {
						Event string `json:"event_id"`
					} `json:"m.relates_to"`
					Applications map[string]any `json:"application"`
					Mentions     struct {
						User []string `json:"user_ids"`
						Room bool     `json:"room"`
					} `json:"m.mentions"`
				} `json:"content"`
			}
			if e != nil || json.Unmarshal(raw, &plaintext) != nil || plaintext.Kind != "org.matrix.msc4075.rtc.notification" || plaintext.Content.Kind != "ring" ||
				plaintext.Content.Slot != "" || plaintext.Content.Relation.Event != "$joined" || plaintext.Content.Applications["device_id"] != pin.Device ||
				len(plaintext.Content.Mentions.User) != 1 || plaintext.Content.Mentions.User[0] != fixtureOther.String() || plaintext.Content.Mentions.Room {
				t.Fatal("legacy client cannot correlate the scoped ring", e)
			}
			notices++
			return reply(`{"event_id":"$legacy-ring"}`)
		case req.Method == "GET" && strings.HasSuffix(req.URL.Path, "/state"):
			if len(body) == 0 {
				return reply("[]")
			}
			return reply(fmt.Sprintf(`[{"type":"org.matrix.msc3401.call.member","sender":%q,"state_key":%q,"event_id":%q,"content":%s}]`,
				own.User, own.StateKey(), stateID, body))
		case req.Method == "PUT" && req.URL.Query().Has("org.matrix.msc4140.delay"):
			armed++
			if armed != 1 || body != nil {
				t.Fatal("leave was not armed first")
			}
			return reply(`{"delay_id":"profile-legacy-owned"}`)
		case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/profile-legacy-owned"):
			var q map[string]string
			if json.NewDecoder(req.Body).Decode(&q) != nil || q["action"] != "cancel" {
				t.Fatal("incorrect owned timer cleanup")
			}
			cancelled++
			return reply("{}")
		case req.Method == "PUT" && strings.HasSuffix(req.URL.Path, own.StateKey()):
			raw, e := io.ReadAll(req.Body)
			if e != nil {
				t.Fatal(e)
			}
			if string(raw) == "{}" {
				body, stateID = raw, "$left"
				withdrawn++
				return reply(`{"event_id":"$left"}`)
			}
			var state struct {
				Member  string `json:"membershipID"`
				Created uint64 `json:"created_ts"`
			}
			if json.Unmarshal(raw, &state) != nil || state.Member != own.Member || state.Created == 0 || armed != 1 {
				t.Fatal("incorrect exact legacy membership")
			}
			body, stateID = raw, "$joined"
			return reply(`{"event_id":"$joined"}`)
		}
		t.Fatalf("unexpected legacy room operation %s %s", req.Method, req.URL)
		return nil, nil
	}
	var active atomic.Bool
	active.Store(true)
	m, e := p.NewOwnedMembership(ctx, ctx, OwnedMembershipPlan{
		Format: membership.RoomState, Room: own.Room, Slot: own.Slot, LegacyJournal: j,
		Target:             focus.Target{Flow: focus.LegacyOpenID, URL: "https://matrix.example.invalid/livekit/jwt"},
		LegacyDelayedLeave: 8 * time.Second, Current: active.Load, CleanupCurrent: func() bool { return true },
		State: state, CanAlert: func(u string) bool { return u == fixtureOther.String() },
		RoomRecipients: RoomRecipients{Room: fixtureRoom, Current: active.Load, Approved: []admission.DeviceProof{{
			User: fixtureOther.String(), Device: receiver.String(), Confirmed: true, SigningKey: toPublic(sign.String()), IdentityKey: toPublic(curve.String()),
		}}},
	})
	if e != nil {
		t.Fatal(e)
	}
	before, e := m.Join(ctx)
	if e != nil || before.Owner.Member != own.Member || before.CreatedMS == 0 || before.EventID != "$joined" || !m.Live() {
		t.Fatalf("legacy receipt not exact and current: %+v, %v", before, e)
	}
	if got, e := m.Notify(ctx, fixtureOther.String(), true, func() bool { return true }); e != nil || got != "$legacy-ring" || notices != 1 {
		t.Fatal(got, e)
	}
	if _, e = m.Notify(ctx, fixtureOther.String(), true, func() bool { return true }); e == nil || notices != 1 {
		t.Fatal("legacy ring resent after acknowledgement", e)
	}
	active.Store(false)
	if m.Live() {
		t.Fatal("lost call evidence left legacy publication writable")
	}
	if e = m.Close(ctx); e != nil || withdrawn != 1 || cancelled != 1 || armed != 1 {
		t.Fatalf("normal call liveness end lost independent legacy cleanup: %v", e)
	}
	if scope, e := p.cfg.store().GetOutboundGroupSession(ctx, fixtureRoom); e != nil || scope != nil {
		t.Fatal("legacy notice retained outbound room key after close", e)
	}
}
