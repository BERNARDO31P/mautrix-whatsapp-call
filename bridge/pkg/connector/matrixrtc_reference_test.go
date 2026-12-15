package connector

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func rtcColdFixture(now time.Time) (*event.Event, *event.Event) {
	identity := func(seed byte) string { return base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{seed}, 32)) }
	makeEvent := func(eventID id.EventID, kind string) *event.Event {
		e := &event.Event{
			RoomID: "!room:example.org", ID: eventID, Sender: "@alice:example.org",
			Timestamp: now.Add(-time.Second).UnixMilli(),
			Type:      rtcEventType(kind, event.MessageEventType),
		}
		e.Mautrix.WasEncrypted = true
		e.Mautrix.TrustState = id.TrustStateCrossSignedTOFU
		e.Mautrix.TrustSource = &id.Device{
			UserID: e.Sender, DeviceID: "PHONE", IdentityKey: id.IdentityKey(identity(3)), SigningKey: id.SigningKey(identity(4)),
		}
		return e
	}
	invite, member := makeEvent("$invite", rtcInviteStable), makeEvent("$member", rtcMemberWire)
	member.Unsigned.StickyDurationTTL.Duration = 50 * time.Second
	member.Content.VeryRaw = json.RawMessage(`{"slot_id":"m.call#room","msc4354_sticky_key":"JOIN","member":{"id":"JOIN","membership":"join"},"application":{"type":"m.call"}}`)
	return invite, member
}

func TestColdRTCReferenceRequiresExactAuthenticatedStickyJoin(t *testing.T) {
	now := time.Unix(300000, 0)
	for _, tc := range []struct {
		name   string
		change func(*event.Event, *event.Event)
	}{
		{"valid", nil},
		{"wrong room", func(_, m *event.Event) { m.RoomID = "!elsewhere:example.org" }},
		{"wrong event", func(_, m *event.Event) { m.ID = "$different" }},
		{"wrong sender", func(_, m *event.Event) { m.Sender = "@bob:example.org" }},
		{"wrong device", func(_, m *event.Event) { m.Mautrix.TrustSource.DeviceID = "OTHER" }},
		{"changed signing key", func(_, m *event.Event) {
			m.Mautrix.TrustSource.SigningKey = id.SigningKey(m.Mautrix.TrustSource.IdentityKey)
		}},
		{"forwarded key", func(_, m *event.Event) { m.Mautrix.ForwardedKeys = true }},
		{"plaintext", func(_, m *event.Event) { m.Mautrix.WasEncrypted = false }},
		{"not independently trusted", func(_, m *event.Event) { m.Mautrix.TrustState = id.TrustStateUnset }},
		{"redacted", func(_, m *event.Event) { m.Unsigned.RedactedBecause = &event.Event{} }},
		{"soft failed", func(_, m *event.Event) { m.Unsigned.ElementSoftFailed = true }},
		{"state dialect", func(_, m *event.Event) { key := ""; m.StateKey = &key }},
		{"wrong type", func(_, m *event.Event) { m.Type.Type = rtcMemberLegacy }},
		{"no TTL", func(_, m *event.Event) { m.Unsigned.StickyDurationTTL.Duration = 0 }},
		{"expired during fetch", func(_, m *event.Event) { m.Unsigned.StickyDurationTTL.Duration = 20 * time.Millisecond }},
		{"too old", func(_, m *event.Event) { m.Timestamp = now.Add(-rtcMemberLifetime - time.Millisecond).UnixMilli() }},
		{"future timestamp", func(_, m *event.Event) { m.Timestamp = now.Add(rtcReferenceSkew + time.Millisecond).UnixMilli() }},
		{"different slot", func(_, m *event.Event) {
			m.Content.VeryRaw = bytes.ReplaceAll(m.Content.VeryRaw, []byte("m.call#room"), []byte("m.call#another"))
		}},
		{"different sticky key", func(_, m *event.Event) {
			m.Content.VeryRaw = bytes.Replace(m.Content.VeryRaw, []byte(`"JOIN"`), []byte(`"OTHER"`), 1)
		}},
		{"missing sticky key", func(_, m *event.Event) {
			m.Content.VeryRaw = bytes.Replace(m.Content.VeryRaw, []byte(`"msc4354_sticky_key":"JOIN",`), nil, 1)
		}},
		{"leave", func(_, m *event.Event) {
			m.Content.VeryRaw = bytes.ReplaceAll(m.Content.VeryRaw, []byte(`"join"`), []byte(`"leave"`))
		}},
		{"bad invite", func(i, _ *event.Event) { i.Mautrix.TrustState = id.TrustStateUnset }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invite, member := rtcColdFixture(now)
			if tc.change != nil {
				tc.change(invite, member)
			}
			record, ok := decodeColdRTCReference(invite, member, "$member", matrixRTCSlotDefault, now.Add(-100*time.Millisecond), now)
			if ok != (tc.change == nil) {
				t.Fatalf("validated=%t record=%+v", ok, record)
			}
			if ok && (record.memberID != "JOIN" || record.deviceID != "PHONE" || record.format != "msc" ||
				record.expires != now.Add(50*time.Second-100*time.Millisecond) || record.signingKey == "" || record.identityKey == "") {
				t.Fatalf("wrong authenticated cold event pin: %+v", record)
			}
		})
	}
}

func awaitColdRTCLookups(t *testing.T, wa *WhatsAppConnector) {
	t.Helper()
	until := time.After(3 * time.Second)
	for {
		wa.rtcMu.Lock()
		active := len(wa.rtcColdLookups)
		wa.rtcMu.Unlock()
		if active == 0 {
			return
		}
		select {
		case <-until:
			t.Fatal("cold reference lookup did not complete")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestColdRTCReferenceObservesConcurrentLeaveAndInviteCancellation(t *testing.T) {
	for _, why := range []string{"valid", "leave", "cancel", "warm copy wins"} {
		t.Run(why, func(t *testing.T) {
			wa := &WhatsAppConnector{}
			invite, member := rtcColdFixture(time.Now())
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			started, release := make(chan struct{}, 1), make(chan struct{})
			wa.startColdRTCReference(ctx, invite, member.ID, matrixRTCSlotDefault,
				func(_ context.Context, room id.RoomID, id id.EventID) (*event.Event, error) {
					if room != invite.RoomID || id != member.ID {
						t.Error("lookup targeted another room or event")
					}
					started <- struct{}{}
					<-release
					return member, nil
				})
			select {
			case <-started:
			case <-time.After(time.Second):
				close(release)
				t.Fatal("cold reference lookup did not start")
			}
			switch why {
			case "leave":
				leave := *member
				leave.ID = "$withdrawal"
				leave.Content.VeryRaw = bytes.ReplaceAll(member.Content.VeryRaw, []byte(`"join"`), []byte(`"leave"`))
				wa.handleMatrixRTCMember(ctx, &leave)
			case "cancel":
				cancel()
			case "warm copy wins":
				wa.handleMatrixRTCMember(ctx, member)
			}
			before, hadWarm := wa.lookupRTCMemberReference(member.RoomID.String(), member.ID.String(), member.Sender.String())
			close(release)
			awaitColdRTCLookups(t, wa)
			record, ok := wa.lookupRTCMemberReference(member.RoomID.String(), member.ID.String(), member.Sender.String())
			if why == "cancel" {
				if ok {
					t.Fatal("cancelled invite published a cache entry")
				}
				return
			}
			if !ok || record.withdrawn != (why == "leave") {
				t.Fatalf("incorrect final referenced membership: %+v present=%t", record, ok)
			}
			if why == "warm copy wins" && (!hadWarm || before != record) {
				t.Fatal("HTTP lookup replaced an independently observed record")
			}
			if why == "leave" {
				wa.handleMatrixRTCMember(context.Background(), member)
				again, _ := wa.lookupRTCMemberReference(member.RoomID.String(), member.ID.String(), member.Sender.String())
				if !again.withdrawn {
					t.Fatal("delayed positive event undid authenticated leave")
				}
			}
		})
	}
}

func TestColdRTCReferenceDoesNotFetchKnownOrOverflowedMemberships(t *testing.T) {
	wa := &WhatsAppConnector{}
	now := time.Now()
	invite, member := rtcColdFixture(now)
	get := func(context.Context, id.RoomID, id.EventID) (*event.Event, error) {
		t.Error("known or temporarily unsafe cold reference was fetched")
		return nil, nil
	}
	wa.handleMatrixRTCMember(context.Background(), member)
	wa.startColdRTCReference(context.Background(), invite, member.ID, matrixRTCSlotDefault, get)
	awaitColdRTCLookups(t, wa)

	wa.rtcMu.Lock()
	for i := 0; i <= rtcMSCLeaveLimit; i++ {
		wa.rememberRTCMSCWithdrawalLocked(rtcMSCMemberKey{
			room: string(invite.RoomID), slot: matrixRTCSlotDefault, sender: string(invite.Sender),
			device: "PHONE", member: string(rune(0x1000 + i)),
		}, now)
	}
	if !wa.rtcColdBlockedUntil.After(now) || len(wa.rtcMSCWithdrawals) != rtcMSCLeaveLimit {
		wa.rtcMu.Unlock()
		t.Fatal("unretained leave did not suspend cold lookups at the bound")
	}
	wa.rtcMu.Unlock()
	wa.startColdRTCReference(context.Background(), invite, "$unseen", matrixRTCSlotDefault, get)
	awaitColdRTCLookups(t, wa)
}

func TestColdRTCReferenceBoundsAndCoalescesConcurrentFetches(t *testing.T) {
	wa := &WhatsAppConnector{}
	invite, _ := rtcColdFixture(time.Now())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan id.EventID, rtcColdLookupLimit+2)
	get := func(ctx context.Context, _ id.RoomID, eventID id.EventID) (*event.Event, error) {
		entered <- eventID
		<-ctx.Done()
		return nil, ctx.Err()
	}
	for i := 0; i < rtcColdLookupLimit; i++ {
		ref := id.EventID(fmt.Sprintf("$join-%d", i))
		wa.startColdRTCReference(ctx, invite, ref, matrixRTCSlotDefault, get)
		wa.startColdRTCReference(ctx, invite, ref, matrixRTCSlotDefault, get)
	}
	wa.startColdRTCReference(ctx, invite, "$one-too-many", matrixRTCSlotDefault, get)
	resolved := make(map[id.EventID]bool)
	deadline := time.After(time.Second)
	for i := 0; i < rtcColdLookupLimit; i++ {
		select {
		case ref := <-entered:
			if resolved[ref] || ref == "$one-too-many" {
				t.Fatalf("duplicate or out-of-budget request: %s", ref)
			}
			resolved[ref] = true
		case <-deadline:
			t.Fatal("full lookup budget did not start")
		}
	}
	cancel()
	awaitColdRTCLookups(t, wa)
	select {
	case unexpected := <-entered:
		t.Fatalf("unexpected extra lookup: %s", unexpected)
	default:
	}
}
