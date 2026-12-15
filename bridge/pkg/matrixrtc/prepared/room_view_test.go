package prepared

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix/event"
)

func rawState(t *testing.T, kind, key, raw string, stamp time.Time) *event.Event {
	t.Helper()
	e := &event.Event{RoomID: fixtureRoom, ID: "$state", Type: event.NewEventType(kind),
		StateKey: &key, Sender: fixtureOther, Timestamp: stamp.UnixMilli()}
	if err := json.Unmarshal([]byte(raw), &e.Content); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestRoomProjectionCombinesActualGoOlmAndEncryptedSlotAdmission(t *testing.T) {
	ctx := context.Background()
	mach, p, evt, now := stickyFixture(t, false, nil)
	const slot = "m.call#room"
	const devID = "AUTHENTICATED"
	const epoch = 8
	dev, err := mach.CryptoStore.GetDevice(ctx, fixtureOther, devID)
	if err != nil || dev == nil {
		t.Fatal("fixture absent")
	}
	arr := func(v string) [32]byte {
		raw, err := base64.RawStdEncoding.DecodeString(v)
		if err != nil || len(raw) != 32 {
			t.Fatal("invalid fixture device key")
		}
		return [32]byte(raw)
	}
	g, err := admission.New(admission.Config{Room: string(fixtureRoom), Slot: slot, Format: membership.MSC, ControllerUser: p.User, ControllerDevice: p.Device,
		RemoteUser: string(fixtureOther), RemoteDevice: devID, FeedEpoch: epoch})
	if err != nil {
		t.Fatal(err)
	}
	view := ViewReader{Machine: mach, Lease: fixtureLease(true), Own: p, Room: fixtureRoom, Slot: slot, Format: membership.MSC}
	snapshot := RoomSnapshot{Room: fixtureRoom, Epoch: epoch, Revision: 3, ObservedAt: now, RoomJoined: true, StateLive: true, StickyLive: true,
		Encryption: rawState(t, "m.room.encryption", "", `{"algorithm":"m.megolm.v1.aes-sha2"}`, now),
		SlotEvents: []*event.Event{rawState(t, "m.rtc.slot", slot, `{"status":"open","application":{"type":"m.call"},"encryption":{"type":"m.per_member"}}`, now)},
		Sticky:     []*event.Event{evt}}
	exp, err := view.Apply(ctx, g, string(fixtureOther), devID, snapshot, now)
	if err != nil || !exp.Equal(evt.GetStickyUntil()) {
		t.Fatalf("view failed or has incorrect expiry: %v %v", exp, err)
	}
	invite := admission.Invitation{User: string(fixtureOther), Device: devID, JoinID: "join", EventID: string(evt.ID), SigningKey: arr(dev.SigningKey.String()), IdentityKey: arr(dev.IdentityKey.String())}
	check, err := g.BeginDial(invite)
	if err != nil || check.ObservedIntent() != "m.audio" {
		t.Fatalf("projected verified caller not admitted: %v", err)
	}
	if !errors.Is(g.MayPresentIncomingRing(), admission.ErrTopology) {
		t.Fatal("existing caller did not block incoming ring")
	}

	old := snapshot
	old.Revision--
	old.PendingSticky = true
	if _, err = view.Apply(ctx, g, string(fixtureOther), devID, old, now); !errors.Is(err, admission.ErrObsoleteView) {
		t.Fatalf("late failure was not stale: %v", err)
	}
	if _, err = g.BeginDial(invite); err != nil {
		t.Fatal("older failed observation revoked newer feed")
	}
	snapshot.Revision++
	snapshot.PendingSticky = true
	if _, err = view.Apply(ctx, g, string(fixtureOther), devID, snapshot, now); !errors.Is(err, ErrRoomViewUnavailable) {
		t.Fatal("pending ciphertext did not revoke admission")
	}
	snapshot.Revision++
	snapshot.PendingSticky = false
	snapshot.Sticky = nil
	if _, err = view.Apply(ctx, g, string(fixtureOther), devID, snapshot, now); !errors.Is(err, admission.ErrNoLiveViews) {
		t.Fatal("broken view reseeded from a locally empty projection")
	}
}

func TestUnknownLegacyShapeAndSlotAliasConflictFailClosed(t *testing.T) {
	_, p, _ := exampleAccount(t)
	now := time.Now()
	const slot = "m.call#room"
	v := ViewReader{Own: p, Room: fixtureRoom, Slot: slot, Format: membership.RoomState}
	mk := func(typ, key, raw string) *event.Event { return rawState(t, typ, key, raw, now) }
	if _, err := v.slotOpen([]*event.Event{
		mk("m.rtc.slot", slot, `{"status":"open","application":{"type":"m.call"},"encryption":{"type":"m.per_member"}}`),
		mk("org.matrix.msc4143.rtc.slot", slot, `{"status":"closed"}`),
	}); !errors.Is(err, ErrRoomViewUnavailable) {
		t.Fatal("conflicting aliases opened slot")
	}
	legacy := []*event.Event{mk(membership.LegacyMember, "known", `{"memberships":[{"device_id":"other"}]}`)}
	if _, err := v.legacyEvents(legacy); !errors.Is(err, ErrRoomViewUnavailable) {
		t.Fatal("unsupported active legacy form made view appear empty")
	}
	legacy[0] = mk(membership.LegacyMember, "known", `{"memberships":[]}`)
	if got, err := v.legacyEvents(legacy); err != nil || len(got) != 0 {
		t.Fatalf("exact legacy tombstone was not empty: %+v %v", got, err)
	}
}
