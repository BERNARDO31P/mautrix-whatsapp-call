package prepared

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const fixtureRoom id.RoomID = "!rtc:example.invalid"
const fixtureOther id.UserID = "@caller:example.invalid"
const fixtureBody = `{"slot_id":"m.call#room","msc4354_sticky_key":"join","member":{"id":"join","membership":"join","device_id":"CLAIMED"},"application":{"type":"m.call","intent":"m.audio"}}`

func stickyFixture(t *testing.T, ownSender bool, modify func(*crypto.InboundGroupSession, *id.Device)) (*crypto.OlmMachine, Pin, *event.Event, time.Time) {
	return protectedRoomFixture(t, ownSender, membership.UnstableMember, fixtureBody, modify)
}

func protectedRoomFixture(t *testing.T, ownSender bool, eventType, contents string, modify func(*crypto.InboundGroupSession, *id.Device)) (*crypto.OlmMachine, Pin, *event.Event, time.Time) {

	t.Helper()
	ctx := context.Background()
	account, p, fresh := exampleAccount(t)
	c, server := clientFor(t, p, p.Device)
	store := crypto.NewMemoryStore(nil)
	if err := store.PutAccount(ctx, account); err != nil {
		t.Fatal(err)
	}
	mach, err := LoadVerified(ctx, c, server, store, mautrix.NewMemoryStateStore().(crypto.StateStore), fixtureLease(true), p, fresh)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mach.Destroy)
	mach.DisableDecryptKeyFetching = true
	sender := fixtureOther
	senderAccount := crypto.NewOlmAccount()
	device := id.DeviceID("AUTHENTICATED")
	if ownSender {
		sender = id.UserID(p.User)
		senderAccount = account
		device = id.DeviceID(p.Device)
	}
	signing, identity, err := senderAccount.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	out, err := olm.NewOutboundGroupSession()
	if err != nil {
		t.Fatal(err)
	}
	sess, err := crypto.NewInboundGroupSession(identity, signing, fixtureRoom, out.Key(), time.Hour, 600, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	sess.SourceUser = sender
	dev := &id.Device{UserID: sender, DeviceID: device, SigningKey: signing, IdentityKey: identity, Trust: id.TrustStateVerified}
	if modify != nil {
		modify(sess, dev)
	}
	if err = mach.StoreGroupSession(ctx, sess); err != nil {
		t.Fatal(err)
	}
	if !ownSender {
		if err = store.PutDevice(ctx, sender, dev); err != nil {
			t.Fatal(err)
		}
	}
	payload := []byte(fmt.Sprintf(`{"room_id":%q,"type":%q,"content":%s}`, fixtureRoom, eventType, contents))
	cipher, err := out.Encrypt(payload)
	if err != nil {
		t.Fatal(err)
	}
	var content event.Content
	raw := fmt.Sprintf(`{"algorithm":"m.megolm.v1.aes-sha2","ciphertext":%q,"session_id":%q,"sender_key":%q}`, cipher, out.ID(), identity)
	if err = json.Unmarshal([]byte(raw), &content); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	return mach, p, &event.Event{RoomID: fixtureRoom, Sender: sender, ID: "$real-megolm",
		Type: event.EventEncrypted, Timestamp: now.Add(-time.Second).UnixMilli(), Content: content,
		Sticky: &event.Sticky{Duration: jsontime.Milliseconds{Duration: 15 * time.Second}}}, now
}

func TestGoOlmStickyMembershipPreservesAuthenticatedDeviceNotPayloadClaim(t *testing.T) {
	for _, own := range []bool{false, true} {
		t.Run(fmt.Sprint(own), func(t *testing.T) {
			mach, p, evt, now := stickyFixture(t, own, nil)
			got, err := ProjectStickyMember(context.Background(), mach, fixtureLease(true), p, membership.MSC, fixtureRoom, evt, now)
			wanted := "AUTHENTICATED"
			if own {
				wanted = p.Device
			}
			if err != nil || got.Device != wanted || got.DeviceKind != membership.Decrypted || got.MemberID != "join" || got.JoinedAtMS != 0 {
				t.Fatalf("unexpected sticky member: %+v: %v", got, err)
			}
		})
	}
}

func TestUnreadableStickyNeverCountsAsEmptyOrTrustsUnsignedProvenance(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*crypto.InboundGroupSession, *id.Device)
	}{
		{"backup", func(s *crypto.InboundGroupSession, _ *id.Device) { s.KeySource = id.KeySourceBackup }},
		{"forwarded", func(s *crypto.InboundGroupSession, _ *id.Device) { s.ForwardingChains = []string{string(s.SenderKey)} }},
		{"wrong sender", func(s *crypto.InboundGroupSession, _ *id.Device) { s.SourceUser = "@different:example.invalid" }},
		{"unverified", func(_ *crypto.InboundGroupSession, d *id.Device) { d.Trust = id.TrustStateUnset }},
		{"deleted", func(_ *crypto.InboundGroupSession, d *id.Device) { d.Deleted = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mach, p, evt, now := stickyFixture(t, false, tc.change)
			if _, err := ProjectStickyMember(context.Background(), mach, fixtureLease(true), p, membership.MSC, fixtureRoom, evt, now); !errors.Is(err, ErrStickyUnknown) {
				t.Fatalf("accepted untrusted origin: %v", err)
			}
		})
	}
}

func TestStickyExpiryAndLegacyClaimDoNotBecomeAuthenticated(t *testing.T) {
	mach, p, evt, now := stickyFixture(t, false, nil)
	if _, err := ProjectStickyMember(context.Background(), mach, fixtureLease(true), p, membership.MSC, fixtureRoom, evt, now.Add(time.Hour)); !errors.Is(err, ErrStickyExpired) {
		t.Fatalf("expired sticky event kept live: %v", err)
	}
	evt.Type = event.NewEventType(membership.UnstableMember)
	evt.Content = event.Content{}
	if err := json.Unmarshal([]byte(fixtureBody), &evt.Content); err != nil {
		t.Fatal(err)
	}
	for _, format := range []membership.Format{membership.MSC, membership.RoomState} {
		row, err := ProjectStickyMember(context.Background(), nil, fixtureLease(true), p, format, fixtureRoom, evt, now)
		if err != nil || row.DeviceKind == membership.Decrypted || format == membership.MSC && row.Device != "" || format == membership.RoomState && row.Device != "CLAIMED" {
			t.Fatalf("plaintext claim acquired encrypted authority: %+v %v", row, err)
		}
	}
}
