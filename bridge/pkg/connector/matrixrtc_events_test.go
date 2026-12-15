package connector

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestRTCInviteCommitRechecksReferencedParticipation(t *testing.T) {
	now := time.Unix(10, 0)
	room, event := "!call:example.org", "$sender-join"
	key := rtcMemberEventKey(room, event)
	original := rtcMemberRecord{
		sticky: true, memberID: "generation-1", deviceID: "A", format: "msc",
		slotID: "m.call#room", sender: "@alice:example.org", expires: now.Add(time.Minute),
	}
	for _, tc := range []struct {
		name      string
		cached    *rtcMemberRecord
		reference *rtcMemberRecord
		want      bool
	}{
		{"same participation", &original, &original, true},
		{"withdrawn while waiting for portal", nil, &original, false},
		{"expired while waiting for portal", &rtcMemberRecord{sticky: true, memberID: original.memberID, deviceID: "A", format: "msc", slotID: original.slotID, sender: original.sender, expires: now}, &original, false},
		{"replaced device", &rtcMemberRecord{sticky: true, memberID: original.memberID, deviceID: "B", format: "msc", slotID: original.slotID, sender: original.sender, expires: original.expires}, &original, false},
		{"standalone invite still uses worker admission", nil, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wa := &WhatsAppConnector{matrixCallingAttachment: matrixCallingAttachment{rtcMembers: make(map[string]rtcMemberRecord)}}
			if tc.cached != nil {
				wa.rtcMembers[key] = *tc.cached
			}
			wa.rtcMu.Lock()
			got := wa.rtcInviteMayCommitLocked(context.Background(), context.Background(), now.Add(time.Second), now, room, event, tc.reference)
			wa.rtcMu.Unlock()
			if got != tc.want {
				t.Fatalf("commit = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestMatrixRTCMemberForNotification(t *testing.T) {
	wa := &WhatsAppConnector{
		matrixCallingAttachment: matrixCallingAttachment{rtcMembers: map[string]rtcMemberRecord{}},
	}
	roomID := "!room:example.org"
	eventID := "$member"
	sender := "@alice:example.org"
	key := rtcMemberEventKey(roomID, eventID)
	wa.rtcMembers[key] = rtcMemberRecord{
		slotID:  "m.call#room",
		sender:  sender,
		expires: time.Now().Add(time.Minute),
	}

	record, ok := wa.lookupRTCMemberReference(roomID, eventID, sender)
	if !ok {
		t.Fatal("expected referenced MatrixRTC membership to resolve")
	}
	if record.slotID != "m.call#room" {
		t.Fatalf("unexpected record: %+v", record)
	}
	if _, ok = wa.lookupRTCMemberReference(roomID, eventID, "@mallory:example.org"); ok {
		t.Fatal("accepted a notification referencing another sender membership")
	}
}

func TestMatrixRTCMemberForNotificationExpires(t *testing.T) {
	wa := &WhatsAppConnector{
		matrixCallingAttachment: matrixCallingAttachment{rtcMembers: map[string]rtcMemberRecord{}},
	}
	roomID := "!room:example.org"
	eventID := "$expired"
	sender := "@alice:example.org"
	key := rtcMemberEventKey(roomID, eventID)
	wa.rtcMembers[key] = rtcMemberRecord{
		slotID:  "m.call#room",
		sender:  sender,
		expires: time.Now().Add(-time.Second),
	}

	if _, ok := wa.lookupRTCMemberReference(roomID, eventID, sender); ok {
		t.Fatal("accepted an expired MatrixRTC membership reference")
	}
	if _, exists := wa.rtcMembers[key]; exists {
		t.Fatal("expired MatrixRTC membership was not evicted")
	}
}

func TestMentionsGhost(t *testing.T) {
	var content rtcInviteContent
	content.Mentions.UserIDs = []string{"@whatsapp_123:example.org"}
	if !mentionsGhost(&content, "@whatsapp_123:example.org") {
		t.Fatal("explicit ghost mention was not accepted")
	}
	if mentionsGhost(&content, "@whatsapp_456:example.org") {
		t.Fatal("invite for another user was accepted")
	}

	content = rtcInviteContent{}
	content.NotificationType = "ring"
	if !mentionsGhost(&content, "@whatsapp_123:example.org") {
		t.Fatal("legacy room-state notification without m.mentions was rejected")
	}
}

func TestMatrixRTCLegacyMemberShapeIsJoin(t *testing.T) {
	var content rtcMemberContent
	content.SlotID = "m.call#ROOM"
	content.Member.ID = "legacy-membership-id"
	content.Application.Type = "m.call"
	content.Application.Intent = "video"
	isJoin := content.Member.Membership == "join" || (content.Member.Membership == "" && content.Member.ID != "")
	if !isJoin {
		t.Fatal("Element Call legacy member shape was not recognized as a join")
	}
}

func TestInlineRTCFormatUsesAuthenticatedStickyMembership(t *testing.T) {
	wa := &WhatsAppConnector{matrixCallingAttachment: matrixCallingAttachment{rtcMembers: make(map[string]rtcMemberRecord)}}
	room, slot, sender, device := "!room:example.org", "m.call#room", "@alice:example.org", "A"
	record := rtcMemberRecord{sticky: true, slotID: slot, sender: sender, deviceID: device, format: "room_state", expires: time.Now().Add(time.Minute)}
	wa.rtcMembers[rtcMemberEventKey(room, "$old")] = record
	if record := wa.inlineRTCMembership(room, slot, sender, device); record.format != "room_state" || record.eventID != "$old" {
		t.Fatal("missed legacy membership on canonical inline slot")
	}
	if wa.inlineRTCMembership(room, slot, sender, "B").format != "" || wa.inlineRTCMembership("!other:example.org", slot, sender, device).format != "" {
		t.Fatal("matched another device or room")
	}
	record.format = "msc"
	record.expires = record.expires.Add(time.Second)
	wa.rtcMembers[rtcMemberEventKey(room, "$new")] = record
	if wa.inlineRTCMembership(room, slot, sender, device).format != "msc" {
		t.Fatal("older generation selected")
	}
}

func TestIncomingRTCMembershipFormat(t *testing.T) {
	for _, tc := range []struct{ value, want string }{
		{"", "room_state"}, {"room_state", "room_state"}, {"msc", "msc"},
	} {
		got, err := incomingRTCMembershipFormat(tc.value)
		if err != nil || got != tc.want {
			t.Fatalf("format %q: got %q, %v", tc.value, got, err)
		}
	}
	if _, err := incomingRTCMembershipFormat("unsupported"); err == nil {
		t.Fatal("unsupported incoming format accepted")
	}
}

func TestRTCNotificationPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, raw, want string
		valid           bool
	}{
		{"bare", `{}`, "", true},
		{"flat ring", `{"notification_type":"ring"}`, "ring", true},
		{"nested ring", `{"application":{"notification_type":"ring"}}`, "ring", true},
		{"matching ring", `{"notification_type":"ring","application":{"notification_type":"ring"}}`, "ring", true},
		{"flat visual", `{"notification_type":"notification"}`, "notification", true},
		{"nested visual", `{"application":{"notification_type":"notification"}}`, "notification", true},
		{"matching visual", `{"notification_type":"notification","application":{"notification_type":"notification"}}`, "notification", true},
		{"conflicting flat ring", `{"notification_type":"ring","application":{"notification_type":"notification"}}`, "", false},
		{"conflicting nested ring", `{"notification_type":"notification","application":{"notification_type":"ring"}}`, "", false},
		{"unknown flat", `{"notification_type":"unknown"}`, "", false},
		{"unknown nested", `{"notification_type":"ring","application":{"notification_type":"unknown"}}`, "", false},
		{"unknown nested alone", `{"application":{"notification_type":"unknown"}}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var content rtcInviteContent
			if err := json.Unmarshal([]byte(tc.raw), &content); err != nil {
				t.Fatal(err)
			}
			got, valid := rtcNotificationPolicy(&content)
			if got != tc.want || valid != tc.valid {
				t.Fatalf("got %q, %v; want %q, %v", got, valid, tc.want, tc.valid)
			}
		})
	}
}

func TestWaitRTCReferencedMember(t *testing.T) {
	for _, tc := range []struct {
		name           string
		availableAfter int
		recordDevice   string
		cancelled      bool
		want           bool
	}{
		{"already available", 1, "A", false, true},
		{"notification first", 3, "A", false, true},
		{"legacy device absent", 2, "", false, true},
		{"different device", 1, "B", false, false},
		{"missing membership", 100000, "A", false, false},
		{"cancelled before lookup", 1, "A", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			if tc.cancelled {
				cancel()
			}
			calls := 0
			record, ok := waitRTCReferencedMember(ctx, "A", func() (<-chan struct{}, func()) {
				wake := make(chan struct{})
				if tc.availableAfter < 100000 {
					close(wake)
				}
				return wake, func() {}
			}, func() (rtcMemberRecord, bool) {
				calls++
				return rtcMemberRecord{deviceID: tc.recordDevice}, calls >= tc.availableAfter
			})
			if ok != tc.want || (ok && record.deviceID != tc.recordDevice) {
				t.Fatalf("unexpected membership: %+v, %v", record, ok)
			}
			if tc.cancelled && calls != 0 {
				t.Fatal("lookup after cancellation")
			}
			if tc.recordDevice == "B" && calls != 1 {
				t.Fatal("retried wrong device")
			}
		})
	}
}

func TestWaitRTCReferencedMemberCancellationDuringLookup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, ok := waitRTCReferencedMember(ctx, "A", func() (<-chan struct{}, func()) {
		return make(chan struct{}), func() {}
	}, func() (rtcMemberRecord, bool) {
		cancel()
		return rtcMemberRecord{deviceID: "A"}, true
	})
	if ok {
		t.Fatal("accepted membership after cancellation")
	}
}

func TestLegacyRTCJoinTimestamp(t *testing.T) {
	old, future, zero := uint64(10), uint64(30), uint64(0)
	for _, test := range []struct {
		server  int64
		created *uint64
		want    uint64
	}{
		{20, &old, 10}, {25, &old, 10}, {20, &future, 20},
		{20, nil, 0}, {20, &zero, 0}, {-1, &old, 0},
	} {
		if got := legacyRTCJoinTimestamp(test.server, test.created); got != test.want {
			t.Fatalf("got %d, want %d", got, test.want)
		}
	}
}

func TestRTCInvitationIntent(t *testing.T) {
	for _, tc := range []struct {
		top, nested, want string
		ok                bool
	}{
		{"", "", "auto", true}, {"unknown", "", "auto", true},
		{"audio", "", "audio", true}, {"", "video", "video", true},
		{"audio", "audio", "audio", true}, {"video", "audio", "", false},
		{"audio", "video", "", false}, {"unknown", "audio", "audio", true},
	} {
		got, ok := rtcInvitationIntent(tc.top, tc.nested)
		if got != tc.want || ok != tc.ok {
			t.Fatalf("%q/%q: %q %v", tc.top, tc.nested, got, ok)
		}
	}
}

func TestRTCMemberWithdrawalCancelsOnlyItsReferencedDirectCall(t *testing.T) {
	const room = "!room:example.org"
	const sender = "@alice:example.org"
	const slot = "m.call#room"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	key := rtcSessionKey(room, slot)
	wa := &WhatsAppConnector{matrixCallingAttachment: matrixCallingAttachment{rtcOutgoing: map[string]rtcOutgoingSession{
		key: {ctx: ctx, eventID: "$ring", sender: sender, device: "A", cancel: cancel,
			memberReference: rtcMemberEventKey(room, "$current")},
	}}}
	makeEvent := func(eventID, content, device string) *event.Event {
		e := &event.Event{
			ID: id.EventID(eventID), RoomID: id.RoomID(room), Sender: id.UserID(sender),
			Timestamp: 100, Content: event.Content{VeryRaw: json.RawMessage(content)},
		}
		e.Mautrix.WasEncrypted = true
		e.Mautrix.TrustState = id.TrustStateCrossSignedTOFU
		e.Mautrix.TrustSource = &id.Device{UserID: e.Sender, DeviceID: id.DeviceID(device)}
		return e
	}
	wa.handleMatrixRTCMember(context.Background(), makeEvent("$previous", `{"slot_id":"m.call#room","member":{"id":"older","membership":"join"},"application":{"type":"m.call"}}`, "A"))
	wa.handleMatrixRTCMember(context.Background(), makeEvent("$current", `{"slot_id":"m.call#room","member":{"id":"current","membership":"join"},"application":{"type":"m.call"}}`, "A"))
	wa.handleMatrixRTCMember(context.Background(), makeEvent("$oldleave", `{"slot_id":"m.call#room","member":{"id":"older","membership":"leave"}}`, "A"))
	if ctx.Err() != nil {
		t.Fatal("older leave cancelled the replacement")
	}
	wa.handleMatrixRTCMember(context.Background(), makeEvent("$otherdevice", `{"slot_id":"m.call#room","member":{"id":"current","membership":"leave"}}`, "B"))
	if ctx.Err() != nil {
		t.Fatal("wrong device cancelled the call")
	}
	wa.handleMatrixRTCMember(context.Background(), makeEvent("$ourleave", `{"slot_id":"m.call#room","member":{"id":"current","membership":"leave"}}`, "A"))
	if ctx.Err() != context.Canceled {
		t.Fatal("the referenced caller's leave did not cancel the direct call")
	}
	if _, ok := wa.rtcOutgoing[key]; ok {
		t.Fatal("outgoing ownership survived the exact leave")
	}
}

func TestRTCWithdrawnMemberEventCannotBeReplayed(t *testing.T) {
	ctx := context.Background()
	const room = "!room:example.org"
	const sender = "@alice:example.org"
	makeEvent := func(eventID, content string) *event.Event {
		e := &event.Event{
			ID: id.EventID(eventID), RoomID: id.RoomID(room), Sender: id.UserID(sender),
			Timestamp: 100, Content: event.Content{VeryRaw: json.RawMessage(content)},
		}
		e.Mautrix.WasEncrypted = true
		e.Mautrix.TrustState = id.TrustStateCrossSignedTOFU
		e.Mautrix.TrustSource = &id.Device{UserID: e.Sender, DeviceID: "A"}
		return e
	}
	t.Run("sticky", func(t *testing.T) {
		wa := &WhatsAppConnector{}
		join := makeEvent("$join", `{"slot_id":"m.call#room","member":{"id":"one","membership":"join"},"application":{"type":"m.call"}}`)
		leave := makeEvent("$leave", `{"slot_id":"m.call#room","member":{"id":"one","membership":"leave"}}`)
		wa.handleMatrixRTCMember(ctx, join)
		if _, ok := wa.lookupRTCMemberReference(room, "$join", sender); !ok {
			t.Fatal("initial join not cached")
		}
		wa.handleMatrixRTCMember(ctx, leave)
		wa.handleMatrixRTCMember(ctx, join)
		if record, known := wa.lookupRTCMemberReference(room, "$join", sender); !known || !record.withdrawn {
			t.Fatal("withdrawal evidence for the sticky join was lost")
		}
		if got := wa.inlineRTCMembership(room, "m.call#room", sender, "A"); got.format != "" {
			t.Fatal("withdrawn sticky join still selected for inline admission")
		}
		wa.handleMatrixRTCMember(ctx, makeEvent("$new", `{"slot_id":"m.call#room","member":{"id":"two","membership":"join"},"application":{"type":"m.call"}}`))
		if got, ok := wa.lookupRTCMemberReference(room, "$new", sender); !ok || got.memberID != "two" {
			t.Fatal("fresh join was blocked")
		}
	})
	t.Run("legacy", func(t *testing.T) {
		wa := &WhatsAppConnector{}
		join := makeEvent("$join", `{"application":"m.call","call_id":"","device_id":"A","membership_id":"one","created_ts":20}`)
		leave := makeEvent("$leave", "{}")
		leave.Unsigned.PrevContent = &join.Content
		wa.handleMatrixRTCLegacyMember(ctx, join)
		if _, ok := wa.lookupRTCMemberReference(room, "$join", sender); !ok {
			t.Fatal("initial legacy join not cached")
		}
		wa.handleMatrixRTCLegacyMember(ctx, leave)
		wa.handleMatrixRTCLegacyMember(ctx, join)
		if record, known := wa.lookupRTCMemberReference(room, "$join", sender); !known || !record.withdrawn {
			t.Fatal("withdrawal evidence for the legacy join was lost")
		}
		wa.handleMatrixRTCLegacyMember(ctx, makeEvent("$new", `{"application":"m.call","call_id":"","device_id":"A","membership_id":"one","created_ts":40}`))
		if got, ok := wa.lookupRTCMemberReference(room, "$new", sender); !ok || got.joinTS != 40 {
			t.Fatal("new legacy generation was blocked")
		}
	})
}

func TestRTCWithdrawalScope(t *testing.T) {
	record := rtcMemberRecord{slotID: "m.call#room", sender: "@alice:example.org", deviceID: "A", memberID: "join", joinTS: 20}
	key := rtcMemberEventKey("!room:example.org", "$member")
	for _, tc := range []struct {
		room, slot, sender, device, member string
		sticky                             bool
		join                               uint64
		want                               bool
	}{
		{"!room:example.org", "m.call#room", "@alice:example.org", "A", "join", false, 20, true},
		{"!room:example.org", "m.call#room", "@alice:example.org", "B", "join", false, 20, false},
		{"!room:example.org", "m.call#room", "@alice:example.org", "A", "join", false, 10, false},
		{"!room:example.org", "m.call#room", "@alice:example.org", "A", "join", false, 0, false},
		{"!room:example.org", "m.call#room", "@alice:example.org", "A", "join", true, 20, false},
		{"!other:example.org", "m.call#room", "@alice:example.org", "A", "join", false, 20, false},
		{"!room:example.org", "m.call#other", "@alice:example.org", "A", "join", false, 20, false},
	} {
		if rtcWithdrawalMatches(key, record, tc.room, tc.slot, tc.sender, tc.device, tc.member, tc.sticky, tc.join) != tc.want {
			t.Fatalf("unexpected withdrawal result: %+v", tc)
		}
	}
	record.sticky = true
	if !rtcWithdrawalMatches(key, record, "!room:example.org", "m.call#room", "@alice:example.org", "A", "join", true, 0) || rtcWithdrawalMatches(key, record, "!room:example.org", "m.call#room", "@alice:example.org", "", "join", true, 0) {
		t.Fatal("incorrect sticky withdrawal scope")
	}
}

func TestRTCMemberWakeAndExpiry(t *testing.T) {
	wa := &WhatsAppConnector{}
	room, eventID, sender, device := "!room:example.org", "$member", "@alice:example.org", "A"
	key := rtcMemberEventKey(room, eventID)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	registered := make(chan struct{}, 1)
	result := make(chan bool, 1)
	go func() {
		_, ok := waitRTCReferencedMember(ctx, device, func() (<-chan struct{}, func()) {
			wake, release := wa.subscribeRTCMember(key)
			select {
			case registered <- struct{}{}:
			default:
			}
			return wake, release
		}, func() (rtcMemberRecord, bool) {
			return wa.lookupRTCMemberReference(room, eventID, sender)
		})
		result <- ok
	}()
	select {
	case <-registered:
	case <-ctx.Done():
		t.Fatal("waiter did not register")
	}
	other, releaseOther := wa.subscribeRTCMember("other")
	defer releaseOther()
	wa.rtcMu.Lock()
	wa.storeRTCMemberLocked(key, rtcMemberRecord{sticky: true, slotID: "m.call#room", sender: sender, deviceID: device, expires: time.Now().Add(time.Minute)})
	wa.rtcMu.Unlock()
	select {
	case ok := <-result:
		if !ok {
			t.Fatal("missed publication")
		}
	case <-ctx.Done():
		t.Fatal("missed wake")
	}
	select {
	case <-other:
		t.Fatal("unrelated waiter woke")
	default:
	}
	wa.rtcMu.Lock()
	if len(wa.rtcMemberWaiters[key]) != 0 {
		t.Fatal("retained waiter")
	}
	wa.rtcMembersNextSweep = time.Now().Add(time.Minute)
	wa.rtcMembers[key] = rtcMemberRecord{sticky: true, slotID: "m.call#room", sender: sender, deviceID: device, expires: time.Now().Add(-time.Second)}
	wa.rtcMu.Unlock()
	if wa.inlineRTCMembership(room, "m.call#room", sender, device).sticky {
		t.Fatal("accepted expired inline record between sweeps")
	}
	if _, ok := wa.lookupRTCMemberReference(room, eventID, sender); ok {
		t.Fatal("accepted expired reference between sweeps")
	}
	// Cancellation releases its own registration without affecting other waiters.
	cctx, stop := context.WithCancel(context.Background())
	_, ok := waitRTCReferencedMember(cctx, device, func() (<-chan struct{}, func()) { return wa.subscribeRTCMember(key) }, func() (rtcMemberRecord, bool) { stop(); return rtcMemberRecord{}, false })
	if ok || len(wa.rtcMemberWaiters[key]) != 0 {
		t.Fatal("cancelled waiter retained")
	}
}

func TestRTCKnownWithdrawnReferenceStopsWaiting(t *testing.T) {
	room, sender := "!room:example.org", "@alice:example.org"
	key := rtcMemberEventKey(room, "$join")
	wa := &WhatsAppConnector{matrixCallingAttachment: matrixCallingAttachment{rtcMembers: map[string]rtcMemberRecord{
		key: {sender: sender, deviceID: "A", memberID: "join", withdrawn: true, expires: time.Now().Add(time.Minute)},
	}}}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	deferWake := make(chan struct{})
	close(deferWake)
	checks := 0
	_, ok := waitRTCReferencedMember(ctx, "A", func() (<-chan struct{}, func()) {
		checks++
		if checks > 1 {
			stop()
		}
		return deferWake, func() {}
	}, func() (rtcMemberRecord, bool) {
		return wa.lookupRTCMemberReference(room, "$join", sender)
	})
	if ok || checks != 1 {
		t.Fatalf("known withdrawn join waited for another delivery: admitted=%t, subscriptions=%d", ok, checks)
	}
}

func TestRTCIgnoresNonLeaveMembershipAndWakesWaitersForExactLeave(t *testing.T) {
	const room, sender, slot = "!room:example.org", "@alice:example.org", "m.call#room"
	wa := &WhatsAppConnector{}
	makeEvent := func(eventID, content string) *event.Event {
		e := &event.Event{ID: id.EventID(eventID), RoomID: id.RoomID(room), Sender: id.UserID(sender),
			Timestamp: 100, Content: event.Content{VeryRaw: json.RawMessage(content)}}
		e.Mautrix.WasEncrypted = true
		e.Mautrix.TrustState = id.TrustStateCrossSignedTOFU
		e.Mautrix.TrustSource = &id.Device{UserID: e.Sender, DeviceID: "A"}
		return e
	}
	ctx := context.Background()
	for _, malformed := range []string{
		`{"slot_id":"m.call#room","member":{"id":"one","membership":"join"},"application":{"type":"m.whiteboard"}}`,
		`{"slot_id":"m.call#room","member":{"id":"one","membership":"unknown"}}`,
	} {
		wa.handleMatrixRTCMember(ctx, makeEvent("$join", `{"slot_id":"m.call#room","member":{"id":"one","membership":"join"},"application":{"type":"m.call"}}`))
		wa.handleMatrixRTCMember(ctx, makeEvent("$unrelated", malformed))
		if rec := wa.inlineRTCMembership(room, slot, sender, "A"); rec.memberID != "one" {
			t.Error("an unrelated event withdrew a valid call membership")
		}
	}
	wake, unsubscribe := wa.subscribeRTCMember(rtcMemberEventKey(room, "$join"))
	defer unsubscribe()
	wa.handleMatrixRTCMember(ctx, makeEvent("$leave", `{"slot_id":"m.call#room","member":{"id":"one","membership":"leave"}}`))
	select {
	case <-wake:
	default:
		t.Error("the authenticated exact leave did not wake a reference waiter")
	}
}

func TestRTCInviteReadsStableStickyKeyAndRejectsConflictingSpellings(t *testing.T) {
	for _, tc := range []struct {
		name, content, key string
		want               bool
	}{
		{"stable withdrawal", `{"sticky_key":"m.call#room"}`, "m.call#room", true},
		{"unstable", `{"msc4354_sticky_key":"m.call#room"}`, "m.call#room", true},
		{"matching", `{"sticky_key":"m.call#room","msc4354_sticky_key":"m.call#room"}`, "m.call#room", true},
		{"conflict", `{"sticky_key":"m.call#other","msc4354_sticky_key":"m.call#room"}`, "", false},
		{"legacy timeline", `{"slot_id":"m.call#room"}`, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := decodeRTCInviteContent(json.RawMessage(tc.content))
			if ok != tc.want || (ok && got.StickyKey != tc.key) {
				t.Fatalf("resolved sticky key %q (accepted %t), want %q (%t)", got.StickyKey, ok, tc.key, tc.want)
			}
		})
	}
}

func TestRTCRejectsStickyMembershipKeysThatDoNotIdentifyTheMember(t *testing.T) {
	const room, sender = "!room:example.org", "@alice:example.org"
	for _, tc := range []struct {
		name, keys string
		valid      bool
	}{
		{"matching stable key", `"sticky_key":"member"`, true},
		{"matching unstable key", `"msc4354_sticky_key":"member"`, true},
		{"stable points elsewhere", `"sticky_key":"another"`, false},
		{"unstable points elsewhere", `"msc4354_sticky_key":"another"`, false},
		{"conflicting spellings", `"sticky_key":"member","msc4354_sticky_key":"another"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wa := &WhatsAppConnector{}
			makeEvent := func(eventID, content string) *event.Event {
				e := &event.Event{ID: id.EventID(eventID), RoomID: id.RoomID(room), Sender: id.UserID(sender),
					Content: event.Content{VeryRaw: json.RawMessage(content)}}
				e.Mautrix.WasEncrypted = true
				e.Mautrix.TrustState = id.TrustStateCrossSignedTOFU
				e.Mautrix.TrustSource = &id.Device{UserID: e.Sender, DeviceID: "A"}
				return e
			}
			ctx := context.Background()
			wa.handleMatrixRTCMember(ctx, makeEvent("$join", `{"slot_id":"m.call#room","member":{"id":"member","membership":"join"},"application":{"type":"m.call"},`+tc.keys+`}`))
			if _, present := wa.lookupRTCMemberReference(room, "$join", sender); present != tc.valid {
				t.Errorf("join cached=%t, want %t", present, tc.valid)
			}
			wa.handleMatrixRTCMember(ctx, makeEvent("$control", `{"slot_id":"m.call#room","member":{"id":"member","membership":"join"},"application":{"type":"m.call"},"sticky_key":"member"}`))
			wa.handleMatrixRTCMember(ctx, makeEvent("$leave", `{"slot_id":"m.call#room","member":{"id":"member","membership":"leave"},`+tc.keys+`}`))
			if got, present := wa.lookupRTCMemberReference(room, "$control", sender); !present || got.withdrawn != tc.valid {
				t.Errorf("matching event present=%t withdrawn=%t, want withdrawal %t", present, got.withdrawn, tc.valid)
			}
		})
	}
}

func TestRTCStickyReferenceCannotOutliveObservedHomeServerDeadline(t *testing.T) {
	const room, sender, slot = "!room:example.org", "@alice:example.org", "m.call#room"
	mk := func(eventID id.EventID, received time.Time, remaining time.Duration) *event.Event {
		e := &event.Event{ID: eventID, RoomID: room, Sender: sender, Timestamp: received.UnixMilli(),
			Content: event.Content{VeryRaw: json.RawMessage(`{"slot_id":"m.call#room","member":{"id":"member","membership":"join"},"application":{"type":"m.call"},"sticky_key":"member"}`)}}
		e.Mautrix.ReceivedAt = received
		e.Mautrix.WasEncrypted = true
		e.Mautrix.TrustState = id.TrustStateCrossSignedTOFU
		e.Mautrix.TrustSource = &id.Device{UserID: e.Sender, DeviceID: "A"}
		e.Unsigned.StickyDurationTTL.Duration = remaining
		return e
	}
	wa := &WhatsAppConnector{}
	now := time.Now()
	ctx := context.Background()
	wa.handleMatrixRTCMember(ctx, mk("$already-expired", now.Add(-time.Minute), 30*time.Second))
	if _, present := wa.lookupRTCMemberReference(room, "$already-expired", sender); present {
		t.Error("an identified expired sticky event entered the reference cache")
	}
	if got := wa.inlineRTCMembership(room, slot, sender, "A"); got.memberID != "" {
		t.Error("an identified expired sticky event configured inline admission")
	}
	received, ttl := now.Add(-10*time.Second), 90*time.Second
	wa.handleMatrixRTCMember(ctx, mk("$fresh", received, ttl))
	effective := received.Add(ttl)
	if got, present := wa.lookupRTCMemberReference(room, "$fresh", sender); !present || !got.expires.Equal(effective) {
		t.Error("a fresh reference did not preserve remaining lifetime from appservice receipt")
	}
	wa.handleMatrixRTCMember(ctx, mk("$fresh", now.Add(time.Minute), 0))
	if got, present := wa.lookupRTCMemberReference(room, "$fresh", sender); !present || !got.expires.Equal(effective) {
		t.Error("a duplicate lacking sticky metadata moved the same reference deadline")
	}
}
