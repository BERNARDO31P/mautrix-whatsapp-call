package prepared

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestGroupViewIgnoresOnlyExactLocallyRetiredCiphertextAfterAuthenticReplacement(t *testing.T) {
	ctx := context.Background()
	m, own, fresh, now := stickyFixture(t, false, nil)
	_, _, unknown, _ := stickyFixture(t, false, nil)
	old := *unknown
	old.ID = "$original-exact-ack"
	old.Timestamp = fresh.Timestamp - 1000
	digest := func(e *event.Event) [32]byte {
		d, ok := stickyEnvelopeDigest(e.Content.VeryRaw)
		if !ok {
			t.Fatal("fixture has no exact envelope")
		}
		return d
	}
	current := true
	receipt := &LocalStickyReplacement{owner: focus.Owner{Room: fixtureRoom.String(), Slot: "m.call#room", User: fixtureOther.String(), Device: "AUTHENTICATED", Member: "join"},
		old:   []localStickyReceipt{{id: old.ID, digest: digest(&old), expires: now.Add(5 * time.Second)}},
		fresh: localStickyReceipt{id: fresh.ID, digest: digest(fresh), expires: now.Add(10 * time.Second)}, current: func() bool { return current }}
	v := ViewReader{Machine: m, Lease: fixtureLease(true), Own: own, Room: fixtureRoom, Slot: "m.call#room", Format: membership.MSC}
	snapshot := RoomSnapshot{Room: fixtureRoom, Epoch: 1, Revision: 1, ObservedAt: now, RoomJoined: true, StateLive: true, StickyLive: true,
		Encryption: rawState(t, "m.room.encryption", "", `{"algorithm":"m.megolm.v1.aes-sha2"}`, now),
		SlotEvents: []*event.Event{rawState(t, "m.rtc.slot", "m.call#room", `{"status":"open","application":{"type":"m.call"},"encryption":{"type":"m.per_member"}}`, now)},
		Sticky:     []*event.Event{&old, fresh}}
	if _, e := v.Project(ctx, snapshot, now); !errors.Is(e, ErrRoomViewUnavailable) {
		t.Fatal("the child apparently had the original key without a receipt:", e)
	}
	v.localReplacement = receipt
	out, e := v.Project(ctx, snapshot, now)
	if e != nil || len(out.Primary) != 1 || out.Primary[0].EventID != string(fresh.ID) {
		t.Fatal("authentic local replacement did not select the exact updated membership:", e)
	}
	swapped := old
	var altered event.Content
	if e := json.Unmarshal(fresh.Content.VeryRaw, &altered); e != nil {
		t.Fatal(e)
	}
	swapped.Content = altered
	unrelated := old
	unrelated.ID = "$unrelated"
	for _, tc := range []struct {
		name string
		rows []*event.Event
	}{
		{"replacement did not arrive", []*event.Event{&old}},
		{"unrecorded ciphertext", []*event.Event{&old, fresh, &unrelated}},
		{"matching identifier with different bytes", []*event.Event{&swapped, fresh}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			copy := snapshot
			copy.Sticky = tc.rows
			if _, err := v.Project(ctx, copy, now); !errors.Is(err, ErrRoomViewUnavailable) {
				t.Fatal("unsafe skipping was allowed:", err)
			}
		})
	}
	current = false
	if _, e := v.Project(ctx, snapshot, now); !errors.Is(e, ErrRoomViewUnavailable) {
		t.Fatal("expired local authority skipped encrypted events:", e)
	}
}

func TestNewGroupObserverRecognizesOnlyTheExactPreviouslyOwnedChildWithdrawal(t *testing.T) {
	ctx := context.Background()
	m, pin, newGhost, now := stickyFixture(t, false, nil)
	_, _, encryptedOld, _ := stickyFixture(t, false, nil)
	_, _, encryptedWithdrawal, _ := stickyFixture(t, false, nil)
	old, leave := *encryptedOld, *encryptedWithdrawal
	const child = "@retired:example.invalid"
	old.Sender, leave.Sender = child, child
	old.ID, leave.ID = "$known-child-join", "$known-child-leave"
	mkReceipt := func(e *event.Event) localStickyReceipt {
		sum, ok := stickyEnvelopeDigest(e.Content.VeryRaw)
		if !ok {
			t.Fatal("no exact synthetic envelope")
		}
		return localStickyReceipt{id: e.ID, digest: sum, expires: now.Add(5 * time.Second)}
	}
	makeMember := func(user, device, member string, n byte) admission.GroupMember {
		return admission.GroupMember{Peer: admission.Peer{User: user, Device: device, Member: member},
			Device: admission.DeviceProof{User: user, Device: device, Confirmed: true, SigningKey: [32]byte{n}, IdentityKey: [32]byte{n + 1}}}
	}
	human, controller, previous := makeMember("@human:example.invalid", "H", "h", 1), makeMember("@controller:example.invalid", "C", "c", 3), makeMember(child, "R", "retiring-child", 5)
	const slot = "m.call#room"
	room := fixtureRoom.String()
	g := admission.GroupConfig{CallID: "known-group", Room: room, Slot: slot, Format: membership.MSC, FeedEpoch: 1, ProviderEpoch: 1<<32 | 1,
		Human: human, Controller: controller, Ghosts: []admission.GroupGhostBinding{{Participant: "one", ProviderDevice: "1", Ghost: previous}}}
	rows := make([]membership.Candidate, 0, 3)
	joined := map[string]bool{}
	for _, p := range []admission.GroupMember{human, controller, previous} {
		rows = append(rows, membership.Candidate{Room: room, Slot: slot, Sender: p.Peer.User, Device: p.Peer.Device,
			MemberID: p.Peer.Member, Application: "m.call", DeviceKind: membership.Decrypted})
		joined[p.Peer.User] = true
	}
	v := admission.Views{Epoch: 1, Revision: 1, ExpiresAt: now.Add(time.Minute), PrimarySeeded: true, AlternateSeeded: true,
		PrimaryLive: true, AlternateLive: true, RoomJoined: true, RoomEncrypted: true, SlotOpenForPerMemberCall: true, Primary: rows}
	gate, e := admission.CaptureGroup(g, v, joined, now)
	if e != nil {
		t.Fatal(e)
	}
	retire, e := gate.BeginRetirement(g.ProviderEpoch, now)
	if e != nil {
		t.Fatal(e)
	}
	w := &LocalStickyWithdrawal{lease: fixtureLease(true), local: LocalStickyReplacement{owner: focus.Owner{Room: room, Slot: slot, User: child,
		Device: previous.Peer.Device, Member: previous.Peer.Member}, old: []localStickyReceipt{mkReceipt(&old)}, fresh: mkReceipt(&leave), current: func() bool { return true }}}
	if proof, e := w.SealForRetiredFeed(retire, previous.Peer, now); e == nil || proof != nil {
		t.Fatal("local ciphertext receipt without independent observed departure granted permission")
	}
	v.Revision++
	v.Primary = rows[:2]
	if e = retire.Observe(v, joined, now); e != nil {
		t.Fatal(e)
	}
	departed, e := w.SealForRetiredFeed(retire, previous.Peer, now)
	if e != nil || departed == nil {
		t.Fatal("exact locally withdrawn and independently observed child refused:", e)
	}
	reader := ViewReader{Machine: m, Own: pin, Lease: fixtureLease(true), Room: fixtureRoom, Slot: slot, Format: membership.MSC,
		localDepartures: []*LocalStickyDeparture{departed}}
	snapshot := RoomSnapshot{Room: fixtureRoom, Epoch: 1, Revision: 2, ObservedAt: now, RoomJoined: true, StateLive: true, StickyLive: true,
		Encryption: rawState(t, "m.room.encryption", "", `{"algorithm":"m.megolm.v1.aes-sha2"}`, now),
		SlotEvents: []*event.Event{rawState(t, "m.rtc.slot", slot, `{"status":"open","application":{"type":"m.call"},"encryption":{"type":"m.per_member"}}`, now)},
		Sticky:     []*event.Event{&old, &leave, newGhost}}
	projected, e := reader.Project(ctx, snapshot, now)
	if e != nil || len(projected.Primary) != 1 || id.EventID(projected.Primary[0].EventID) != newGhost.ID {
		t.Fatal("observer incorrectly retained or discarded an event:", e)
	}
	for _, bad := range []*event.Event{nil, &event.Event{ID: leave.ID, Sender: id.UserID(child), Type: leave.Type, RoomID: leave.RoomID, Content: old.Content,
		Timestamp: leave.Timestamp, Sticky: leave.Sticky}} {
		snapshot.Sticky = []*event.Event{&old, newGhost}
		if bad != nil {
			snapshot.Sticky = append(snapshot.Sticky, bad)
		}
		if _, e = reader.Project(ctx, snapshot, now); !errors.Is(e, ErrRoomViewUnavailable) {
			t.Fatal("withheld or substituted tombstone allowed ignoring unknown encrypted history:", e)
		}
	}
}
