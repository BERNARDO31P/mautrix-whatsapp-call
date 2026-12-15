package prepared

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix/id"
)

func roomDeltaFixture(t *testing.T, at time.Time, own id.UserID) (focus.RoomDelta, func(id string, body map[string]any, stable bool, stamp time.Time) json.RawMessage) {
	t.Helper()
	pack := func(v any) json.RawMessage {
		t.Helper()
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	state := func(kind, key string, body map[string]any) json.RawMessage {
		return pack(map[string]any{"sender": own, "type": kind, "state_key": key, "origin_server_ts": at.UnixMilli(), "event_id": "$" + kind, "content": body})
	}
	initial := focus.RoomDelta{Position: "p0", RoomPresent: true, Initial: true, State: []json.RawMessage{
		state("m.room.member", string(own), map[string]any{"membership": "join"}),
		state("m.room.encryption", "", map[string]any{"algorithm": "m.megolm.v1.aes-sha2"}),
		state("m.rtc.slot", "m.call#room", map[string]any{"status": "open", "application": map[string]string{"type": "m.call"}, "encryption": map[string]string{"type": "m.per_member"}}),
	}}
	sticky := func(id string, body map[string]any, stable bool, stamp time.Time) json.RawMessage {
		wrapped := map[string]any{"sender": fixtureOther, "type": membership.UnstableMember, "origin_server_ts": stamp.UnixMilli(), "event_id": id, "content": body}
		field := "msc4354_sticky"
		if stable {
			field = "sticky"
		}
		wrapped[field] = map[string]uint64{"duration_ms": 60_000}
		return pack(wrapped)
	}
	return initial, sticky
}

func TestPipelinedRoomDeltaKeepsLegacyStateAndLocallyReplacesExpiredStickyState(t *testing.T) {
	now := time.Now()
	scope := Pin{User: "@owned:example.invalid", Device: "GHOST"}
	initial, sticky := roomDeltaFixture(t, now, id.UserID(scope.User))
	feed, err := NewDeltaFeed(fixtureRoom, id.UserID(scope.User), 3)
	if err != nil {
		t.Fatal(err)
	}
	initial.Limited = true // initial historical timeline is not renewal proof
	if err = feed.Apply("", initial, now); err != nil {
		t.Fatal(err)
	}
	if view, err := feed.Snapshot(now, true); !errors.Is(err, ErrRoomViewUnavailable) || view.StickyLive {
		t.Fatal("a quiet initial room was treated as delivered sticky state")
	}
	const key = "existing-join"
	participant := map[string]any{"slot_id": "m.call#room", "msc4354_sticky_key": key,
		"member": map[string]string{"id": key, "device_id": "MATRIX", "membership": "join"}, "application": map[string]string{"type": "m.call"}}
	leave := map[string]any{"slot_id": "m.call#room", "msc4354_sticky_key": key, "member": map[string]string{"id": key, "membership": "leave"}}
	first := sticky("$old", participant, false, now.Add(-2*time.Second))
	last := sticky("$leave", leave, true, now.Add(-time.Second))
	if err = feed.Apply("p0", focus.RoomDelta{Position: "p1", Timeline: []json.RawMessage{first},
		StickySectionPresent: true, Sticky: []json.RawMessage{last}}, now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	project, err := feed.Snapshot(now.Add(2*time.Millisecond), true)
	if err != nil || len(project.Sticky) != 2 || !project.RoomJoined || !project.StateLive || project.Encryption == nil {
		t.Fatal("delivered room snapshot lost fields")
	}
	gate, err := admission.New(admission.Config{Room: string(fixtureRoom), Slot: "m.call#room", Format: membership.RoomState,
		ControllerUser: scope.User, ControllerDevice: scope.Device, RemoteUser: string(fixtureOther), FeedEpoch: 3, Incoming: true})
	if err != nil {
		t.Fatal(err)
	}
	local := ViewReader{Lease: fixtureLease(true), Own: scope, Room: fixtureRoom, Slot: "m.call#room", Format: membership.RoomState}
	if _, err = local.Apply(context.Background(), gate, string(fixtureOther), "", project, now.Add(2*time.Millisecond)); err != nil || gate.MayPresentIncomingRing() != nil {
		t.Fatalf("newer delivered tombstone did not suppress stale local join: %v", err)
	}
	if err = feed.Apply("p1", focus.RoomDelta{Position: "p2", RoomPresent: true, Limited: true}, now.Add(3*time.Millisecond)); err == nil {
		t.Fatal("limited continuation granted continuity")
	}
	gap, err := feed.Snapshot(now.Add(4*time.Millisecond), true)
	if err == nil || !gap.Interrupted {
		t.Fatal("gap did not revoke view")
	}
	if _, err = local.Apply(context.Background(), gate, string(fixtureOther), "", gap, now.Add(4*time.Millisecond)); err == nil || !errors.Is(gate.MayPresentIncomingRing(), admission.ErrNoLiveViews) {
		t.Fatal("an interrupted feed still permitted calls")
	}
}

func TestRoomDeltaDoesNotReplaceCurrentStateWithOldTimeline(t *testing.T) {
	now := time.Now()
	own := id.UserID("@owned:example.invalid")
	initial, _ := roomDeltaFixture(t, now, own)
	initial.StickySectionPresent = true
	feed, _ := NewDeltaFeed(fixtureRoom, own, 4)
	const old = `{"sender":"@owned:example.invalid","type":"m.room.member","state_key":"@owned:example.invalid","origin_server_ts":1,"event_id":"$old","content":{"membership":"leave"}}`
	initial.Timeline = []json.RawMessage{json.RawMessage(old)}
	if err := feed.Apply("", initial, now); err != nil {
		t.Fatal(err)
	}
	snapshot, err := feed.Snapshot(now, true)
	if err != nil || !snapshot.RoomJoined {
		t.Fatal("initial historical timeline overwrote current joined state")
	}
	if err = feed.Apply("p0", focus.RoomDelta{Position: "new", Timeline: []json.RawMessage{json.RawMessage(old)}}, now.Add(time.Millisecond)); err == nil {
		t.Fatal("missing required-state update was passed through as current")
	}
}

func TestSelectedRoomJoinEvidenceDoesNotBorrowUnknownStateAndTracksDepartures(t *testing.T) {
	now := time.Now()
	own := id.UserID("@owned:example.invalid")
	const wanted = "@selected:example.invalid"
	const unknown = "@unknown:example.invalid"
	const absent = "@not-observed:example.invalid"
	chosen := []string{wanted, absent, string(own)}
	feed, e := NewDeltaFeedForMembers(fixtureRoom, own, 53, chosen)
	if e != nil {
		t.Fatal(e)
	}
	chosen[0] = unknown // the feed must own an immutable selector list.
	state := func(user, kind string, top int) json.RawMessage {
		b, _ := json.Marshal(map[string]any{"type": "m.room.member", "sender": user, "state_key": user,
			"event_id": fmt.Sprintf("$%d", top), "origin_server_ts": now.UnixMilli(), "content": map[string]string{"membership": kind}})
		return b
	}
	initial, _ := roomDeltaFixture(t, now, own)
	initial.StickySectionPresent = true
	initial.State = append(initial.State, state(wanted, "join", 1), state(unknown, "join", 2))
	if e = feed.Apply("", initial, now); e != nil {
		t.Fatal(e)
	}
	first, e := feed.Snapshot(now, true)
	if e != nil || len(first.JoinedUsers) != 2 || !first.JoinedUsers[wanted] || !first.JoinedUsers[string(own)] ||
		first.JoinedUsers[unknown] || first.JoinedUsers[absent] {
		t.Fatal("a missing or unrelated user was inferred to have joined")
	}
	first.JoinedUsers[unknown] = true
	two := focus.RoomDelta{Position: "p1", RoomPresent: true, State: []json.RawMessage{state(wanted, "leave", 3)}, Timeline: []json.RawMessage{state(unknown, "join", 4)}}
	if e = feed.Apply(initial.Position, two, now.Add(time.Millisecond)); e != nil {
		t.Fatal(e)
	}
	next, e := feed.Snapshot(now.Add(2*time.Millisecond), true)
	if e != nil || len(next.JoinedUsers) != 1 || next.JoinedUsers[wanted] || next.JoinedUsers[unknown] || !next.JoinedUsers[string(own)] {
		t.Fatal("previous member left but remained in the projection")
	}
	broken := focus.RoomDelta{Position: "p2", RoomPresent: true, Timeline: []json.RawMessage{state(wanted, "join", 5)}}
	if e = feed.Apply("p1", broken, now.Add(3*time.Millisecond)); !errors.Is(e, ErrRoomViewUnavailable) {
		t.Fatal("a desired state timeline entry without matching current required state was promoted")
	}
	last, e := feed.Snapshot(now.Add(4*time.Millisecond), true)
	if e == nil || !last.Interrupted || len(last.JoinedUsers) != 0 {
		t.Fatal("interrupted roster retained joined user evidence")
	}
}
