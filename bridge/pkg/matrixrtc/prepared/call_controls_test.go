package prepared

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestAuthenticatedDeclineMatchesOnlyTheExactObservedInvitation(t *testing.T) {
	ctx := context.Background()
	var signer admission.DeviceProof
	pub := func(s string) [32]byte {
		b, e := base64.RawStdEncoding.DecodeString(s)
		if e != nil || len(b) != 32 {
			t.Fatal("invalid fixture public key")
		}
		return [32]byte(b)
	}
	m, own, decline, now := protectedRoomFixture(t, false, "org.matrix.msc4310.rtc.decline",
		`{"slot_id":"m.call#room","m.relates_to":{"event_id":"$actual-ring","rel_type":"m.reference"}}`,
		func(_ *crypto.InboundGroupSession, d *id.Device) {
			signer = admission.DeviceProof{User: d.UserID.String(), Device: d.DeviceID.String(), SigningKey: pub(d.SigningKey.String()), IdentityKey: pub(d.IdentityKey.String()), Confirmed: true}
		})
	initial, _ := roomDeltaFixture(t, now, id.UserID(own.User))
	initial.StickySectionPresent = true
	feed, e := NewDeltaFeed(fixtureRoom, id.UserID(own.User), 7)
	if e != nil {
		t.Fatal(e)
	}
	wire, e := json.Marshal(map[string]any{"type": event.EventEncrypted.Type, "content": decline.Content.VeryRaw,
		"event_id": decline.ID, "sender": decline.Sender, "origin_server_ts": decline.Timestamp})
	if e != nil {
		t.Fatal(e)
	}
	initial.Timeline = []json.RawMessage{wire} // context starts after historic timeline
	if e = feed.Apply("", initial, now); e != nil {
		t.Fatal(e)
	}
	if historical, _, e := feed.ControlsAfter(now, 1, true); e != nil || len(historical) != 0 {
		t.Fatal("old initial timeline accepted as an explicit new decision")
	}
	delta := focus.RoomDelta{Position: "p1", Timeline: []json.RawMessage{wire}}
	if e = feed.Apply(initial.Position, delta, now.Add(time.Millisecond)); e != nil {
		t.Fatal(e)
	}
	control, _, e := feed.ControlsAfter(now.Add(2*time.Millisecond), 1, true)
	if e != nil || len(control) != 1 {
		t.Fatal("exact encrypted reply did not reach verification")
	}
	scope := DirectDeclineScope{Room: fixtureRoom, Slot: "m.call#room", Invitation: "$actual-ring", Epoch: 7, Since: 1,
		Deadline: now.Add(time.Minute), Callee: signer, Current: func() bool { return true }}
	if matched, e := MatchEncryptedDecline(ctx, m, fixtureLease(true), own, scope, control[0], now); e != nil || !matched {
		t.Fatalf("actual independently pinned device decline was not recognized: %v", e)
	}
	wrong := scope
	wrong.Invitation = "$other-ring"
	if matched, e := MatchEncryptedDecline(ctx, m, fixtureLease(true), own, wrong, control[0], now); e != nil || matched {
		t.Fatal("decline intended for a different ring was accepted")
	}
	wrong = scope
	wrong.Callee.Device = "OTHER-DEVICE"
	if matched, e := MatchEncryptedDecline(ctx, m, fixtureLease(true), own, wrong, control[0], now); !errors.Is(e, ErrCallControlUntrusted) || matched {
		t.Fatal("different device was credited with decline")
	}
	wrong.AlsoApproved = []admission.DeviceProof{signer}
	var exact admission.DeviceProof
	wrong.Matched = func(p admission.DeviceProof) { exact = p }
	if matched, e := MatchEncryptedDecline(ctx, m, fixtureLease(true), own, wrong, control[0], now); e != nil || !matched || exact != signer {
		t.Fatal("second approved device did not supply its own authenticated decline:", e)
	}
	copyEvt := *control[0].evt
	copyEvt.Type = event.NewEventType("m.rtc.decline")
	copyControl := control[0]
	copyControl.evt = &copyEvt
	if matched, e := MatchEncryptedDecline(ctx, m, fixtureLease(true), own, scope, copyControl, now); e != nil || matched {
		t.Fatal("plaintext spoof took an explicit decline branch")
	}
}

func TestBoundedControlsNeverTurnsDroppedLocallyDeliveredEventsIntoSilence(t *testing.T) {
	now := time.Now()
	own := id.UserID("@own:example.invalid")
	initial, _ := roomDeltaFixture(t, now, own)
	initial.StickySectionPresent = true
	feed, e := NewDeltaFeed(fixtureRoom, own, 15)
	if e != nil {
		t.Fatal(e)
	}
	if e = feed.Apply("", initial, now); e != nil {
		t.Fatal(e)
	}
	pos := initial.Position
	for i := 0; i < maxRoomControls+4; i++ {
		evt := fmt.Sprintf(`{"type":"m.room.encrypted","event_id":"$ctl-%d","sender":"@other:example.invalid","origin_server_ts":%d,"content":{}}`, i, now.UnixMilli())
		next := fmt.Sprintf("ct%d", i)
		if e = feed.Apply(pos, focus.RoomDelta{Position: next, Timeline: []json.RawMessage{json.RawMessage(evt)}}, now); e != nil {
			t.Fatal(e)
		}
		pos = next
	}
	if events, _, e := feed.ControlsAfter(now, 1, true); !errors.Is(e, ErrRoomControlGap) || len(events) != 0 {
		t.Fatal("missing locally received control evidence was treated as empty")
	}
	if events, revision, e := feed.ControlsAfter(now, 10, true); e != nil || len(events) == 0 || revision != maxRoomControls+5 {
		t.Fatalf("retained recent control range was lost: %v len=%d revision=%d", e, len(events), revision)
	}
}
