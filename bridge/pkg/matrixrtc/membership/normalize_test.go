package membership

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

const (
	roomA = "!room-a:example.invalid"
	roomB = "!room-b:example.invalid"
	alice = "@alice:example.invalid"
	bob   = "@bob:example.invalid"
)

func sticky(content string, origin Provenance) Sticky {
	return Sticky{Event: WireEvent{Room: roomA, Sender: alice, ID: "$event", Type: UnstableMember, ServerMS: 1000, Content: json.RawMessage(content)}, Origin: origin}
}

func legacy(sender, key, body string, stamp uint64) WireEvent {
	return WireEvent{Room: roomA, Sender: sender, ID: "$state_" + key, Type: LegacyMember, StateKey: &key, ServerMS: stamp, Content: json.RawMessage(body)}
}

func TestStickyDialectPreservesPublishedAndAuthenticatedDevice(t *testing.T) {
	const body = `{"slot_id":"m.call#room","msc4354_sticky_key":"join1","sticky_key":"join1","member":{"id":"join1","membership":"join","device_id":"CLAIMED"},"application":{"type":"m.call"},"created_ts":12,"transports":{"published":[{"type":"livekit","url":"wss://focus.invalid","custom":true}],"can_subscribe":["livekit"]}}`
	item := sticky(body, Provenance{Encrypted: true, Device: "DECRYPTED"})
	for _, format := range []Format{MSC, RoomState} {
		got, err := NormalizeSticky(format, roomA, item)
		if err != nil || got.Device != "DECRYPTED" || got.DeviceKind != Decrypted || got.Left || len(got.Published) != 1 || len(got.CanSubscribe) != 1 || got.ObservedAtMS != 1000 {
			t.Fatalf("unexpected projection: %+v, %v", got, err)
		}
		if format == MSC && got.JoinedAtMS != 0 || format == RoomState && got.JoinedAtMS != 12 {
			t.Fatalf("timestamp incorrectly became the join generation: %+v", got)
		}
	}
	item.Origin = Provenance{Encrypted: true}
	modern, err := NormalizeSticky(MSC, roomA, item)
	if err != nil || modern.Device != "" || modern.DeviceKind != NoDevice {
		t.Fatal("MSC accepted a content claim as encrypted provenance")
	}
	compat, err := NormalizeSticky(RoomState, roomA, item)
	if err != nil || compat.Device != "CLAIMED" || compat.DeviceKind != Claimed {
		t.Fatal("legacy provenance was promoted")
	}
	if _, err := NormalizeSticky(MSC, roomB, item); !errors.Is(err, ErrInvalidMembership) {
		t.Fatal("other room was accepted")
	}
}

func TestOldStickyJoinAndBareLeaveAreNotGuessedInMSC(t *testing.T) {
	const wire = `{"slot_id":"m.call#ROOM","member":{"id":"join1","device_id":"D1"},"application":{"type":"m.call"},"rtc_transports":[{"type":"livekit","livekit_service_url":"https://focus.invalid"},{"type":"livekit","custom":1}],"msc4354_sticky_key":"join1"}`
	modern, err := NormalizeSticky(MSC, roomA, sticky(wire, Provenance{}))
	if err != nil || !modern.Left || modern.Slot != "m.call#ROOM" || modern.DeviceKind != NoDevice {
		t.Fatalf("inferred legacy join in strict MSC: %+v %v", modern, err)
	}
	compat, err := NormalizeSticky(RoomState, roomA, sticky(wire, Provenance{}))
	if err != nil || compat.Left || compat.Slot != "m.call#room" || compat.DeviceKind != Claimed || len(compat.Published) != 2 || len(compat.CanSubscribe) != 1 {
		t.Fatalf("lost old sticky join: %+v %v", compat, err)
	}
	leave := sticky(`{"msc4354_sticky_key":"join1"}`, Provenance{})
	if _, err := NormalizeSticky(RoomState, roomA, leave); !errors.Is(err, ErrUnscopedLeave) {
		t.Fatal("unscoped leave invented a slot")
	}
	if _, err := NormalizeSticky(MSC, roomA, leave); !errors.Is(err, ErrInvalidMembership) {
		t.Fatal("accepted unscoped leave into MSC")
	}
	if _, err := NormalizeSticky(RoomState, roomA, sticky(`{"sticky_key":"x","msc4354_sticky_key":"y","slot_id":"m.call#room"}`, Provenance{})); !errors.Is(err, ErrInvalidMembership) {
		t.Fatal("disagreeing sticky keys accepted")
	}
}

func legacyBody(call, dev, focus, selection string, created, expires uint64) string {
	return fmt.Sprintf(`{"application":"m.call","call_id":%q,"device_id":%q,"created_ts":%d,"expires":%d,"focus_active":{"focus_selection":%q},"foci_preferred":[{"type":"livekit","livekit_service_url":%q}]}`, call, dev, created, expires, selection, focus)
}

func TestRoomStateUsesOldestLivePerSlotUnlessMultiSFU(t *testing.T) {
	fixtures := []WireEvent{
		legacy(alice, "late", legacyBody("ROOM", "A", "https://own.invalid", "oldest_membership", 140, 500), 145),
		legacy(bob, "old", legacyBody("", "B", "https://older.invalid", "oldest_membership", 80, 500), 100),
		legacy("@expired:example.invalid", "gone", legacyBody("", "X", "https://expired.invalid", "oldest_membership", 40, 1), 60),
		legacy("@this:example.invalid", "multi", legacyBody("", "M", "https://multi.invalid", "multi_sfu", 160, 500), 161),
		legacy("@other:example.invalid", "other", legacyBody("private", "P", "https://other.invalid", "oldest_membership", 20, 500), 30),
		legacy("@future:example.invalid", "clamp", legacyBody("future", "F", "https://future.invalid", "oldest_membership", 9000, 70), 140),
		legacy("@too-old:example.invalid", "unsupported", `{"memberships":[{}],"application":"m.call","device_id":"OLD"}`, 160),
	}
	got := NormalizeLegacyState(roomA, fixtures, 200)
	want := []struct {
		slot, focus     string
		joined, expires uint64
	}{
		{"m.call#room", "https://older.invalid", 140, 640},
		{"m.call#room", "https://older.invalid", 80, 580},
		{"m.call#room", "https://multi.invalid", 160, 660},
		{"m.call#private", "https://other.invalid", 20, 520},
		{"m.call#future", "https://future.invalid", 140, 210},
	}
	if len(got) != len(want) {
		t.Fatalf("wanted %d live rows, got %d", len(want), len(got))
	}
	for i, g := range got {
		w := want[i]
		if g.Slot != w.slot || g.DeviceKind != Claimed || g.JoinedAtMS != w.joined || g.ExpiresMS != w.expires || len(g.Published) != 1 || g.MemberID != g.Sender+":"+g.Device {
			t.Fatalf("entry %d: %+v", i, g)
		}
		f, err := object(g.Published[0])
		if err != nil || text(f["livekit_service_url"]) != w.focus {
			t.Fatalf("entry %d: focus was not %s", i, w.focus)
		}
	}
	if got := NormalizeLegacyState(roomA, fixtures[5:6], 210); len(got) != 0 {
		t.Fatal("membership alive at its exclusive expiry")
	}
}

func TestMergeOnlyShadowsSameSenderAndSlotAndNeverAdmitsStateInMSC(t *testing.T) {
	const key = "shared-key"
	build := func(sender, slot string, kind DeviceKind, left bool) Candidate {
		return Candidate{Room: roomA, Sender: sender, Slot: slot, StickyKey: key, DeviceKind: kind, Left: left}
	}
	state := []Candidate{build(alice, "m.call#room", Claimed, false), build(bob, "m.call#room", Claimed, false), build(alice, "m.call#other", Claimed, false)}
	fromSticky := []Candidate{build(alice, "m.call#room", Decrypted, true)}
	merged, err := MergePublishedCandidates(RoomState, roomA, fromSticky, state)
	if err != nil || len(merged) != 2 || merged[0].Sender != bob || merged[1].Slot != "m.call#other" {
		t.Fatalf("incorrect legacy shadowing: %+v %v", merged, err)
	}
	strict, err := MergePublishedCandidates(MSC, roomA, fromSticky, state)
	if err != nil || len(strict) != 0 {
		t.Fatal("strict MSC used legacy state")
	}
	if _, err := MergePublishedCandidates(RoomState, roomA, append(fromSticky, fromSticky...), state); err == nil {
		t.Fatal("accepted an ambiguous duplicate sticky record")
	}
}

func TestMSC4196IntentPrefersStableUnlessNullOrAbsent(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{`{"intent":"m.audio","m.call.intent":"video"}`, `"m.audio"`},
		{`{"intent":null,"m.call.intent":"audio"}`, `"audio"`},
		{`{"m.call.intent":"audio"}`, `"audio"`},
		{`{"intent":true,"m.call.intent":"audio"}`, `true`},
		{`{"intent":"unknown","m.call.intent":"audio"}`, `"unknown"`},
	} {
		var app map[string]json.RawMessage
		if err := json.Unmarshal([]byte(tc.body), &app); err != nil {
			t.Fatal(err)
		}
		if got := string(callIntent(app)); got != tc.want {
			t.Errorf("%s: intent %s != %s", tc.body, got, tc.want)
		}
	}
}
