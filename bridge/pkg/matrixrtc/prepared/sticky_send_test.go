package prepared

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type capturedSticky struct {
	Kind     string                     `json:"type"`
	Room     string                     `json:"room_id"`
	Content  map[string]json.RawMessage `json:"content"`
	Duration string                     `json:"-"`
}

type stickySenderFixture struct {
	member    *StickyMembership
	supported bool
	current   bool
	approved  id.SessionID
	failSend  bool
	bodies    []capturedSticky
}

func newStickySender(t *testing.T) *stickySenderFixture {
	t.Helper()
	ctx := context.Background()
	acc, p, proof := exampleAccount(t)
	client, err := mautrix.NewClient("https://matrix.example.invalid", id.UserID(p.User), "synthetic-token")
	if err != nil {
		t.Fatal(err)
	}
	client.DeviceID = id.DeviceID(p.Device)
	store := crypto.NewMemoryStore(nil)
	if err = store.PutAccount(ctx, acc); err != nil {
		t.Fatal(err)
	}
	session, err := crypto.NewOutboundGroupSession(fixtureRoom, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	session.Shared = true
	if err = store.AddOutboundGroupSession(ctx, session); err != nil {
		t.Fatal(err)
	}
	decoder, err := olm.NewInboundGroupSession([]byte(session.Internal.Key()))
	if err != nil {
		t.Fatal(err)
	}
	f := &stickySenderFixture{supported: true, current: true, approved: session.ID()}
	replay := map[string]struct{}{}
	auth, err := focus.NewLocalPolicy("matrix.example.invalid")
	if err != nil {
		t.Fatal(err)
	}
	api, err := focus.NewAuthorization(client.HomeserverURL.String(), client.AccessToken, auth, networkStub(func(req *http.Request) (*http.Response, error) {
		reply := func(v string) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(v))}, nil
		}
		switch req.URL.Path {
		case "/_matrix/client/v3/account/whoami":
			return reply(fmt.Sprintf(`{"user_id":%q,"device_id":%q}`, p.User, p.Device))
		case "/_matrix/client/versions":
			if req.Header.Get("Authorization") != "" {
				t.Fatal("unexpected credentials for public capability read")
			}
			return reply(fmt.Sprintf(`{"unstable_features":{"org.matrix.msc4354":%t}}`, f.supported))
		default:
			want := "/_matrix/client/v3/rooms/" + string(fixtureRoom) + "/send/m.room.encrypted/"
			if req.Method != "PUT" || !strings.HasPrefix(req.URL.Path, want) || req.Header.Get("Authorization") != "Bearer synthetic-token" {
				t.Fatalf("incorrect encrypted sender route: %s", req.URL.Path)
			}
			id := strings.TrimPrefix(req.URL.Path, want)
			if !freshMemberID(id) {
				t.Fatal("unsafe send transaction id")
			}
			if _, seen := replay[id]; seen {
				t.Fatal("transaction ID reused")
			}
			replay[id] = struct{}{}
			var outer event.EncryptedEventContent
			raw, err := io.ReadAll(req.Body)
			if err != nil || json.Unmarshal(raw, &outer) != nil || outer.Algorithm != "m.megolm.v1.aes-sha2" || outer.SessionID != session.ID() ||
				strings.Contains(string(raw), "msc4354_sticky_key") || strings.Contains(string(raw), string(fixtureOther)) {
				t.Fatal("membership identity or recipients leaked outside room ciphertext")
			}
			plaintext, _, err := decoder.Decrypt(outer.MegolmCiphertext)
			var decoded capturedSticky
			if err != nil || json.Unmarshal(plaintext, &decoded) != nil || decoded.Room != string(fixtureRoom) {
				t.Fatal("real prepared Go Megolm output not decryptable")
			}
			decoded.Duration = req.URL.Query().Get("org.matrix.msc4354.sticky_duration_ms")
			f.bodies = append(f.bodies, decoded)
			if f.failSend {
				return nil, errors.New("synthetic network error after accepting ciphertext")
			}
			return reply(fmt.Sprintf(`{"event_id":"$sent%d"}`, len(f.bodies)))
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	m, err := LoadVerified(ctx, client, api, store, mautrix.NewMemoryStateStore().(crypto.StateStore), fixtureLease(true), p, proof)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Destroy)
	member, err := NewStickyMemberID()
	if err != nil {
		t.Fatal(err)
	}
	f.member, err = NewStickyMembership(ctx, m, api, fixtureLease(true), p, StickyScope{
		Owner:       focus.Owner{Room: string(fixtureRoom), Slot: "m.call#room", User: p.User, Device: p.Device, Member: member},
		Transport:   focus.Target{Flow: focus.MSC4195, URL: "wss://matrix.example.invalid/livekit/sfu", ServerName: "matrix.example.invalid"},
		JoinCurrent: func() bool { return f.current }, CleanupCurrent: func() bool { return true },
		ConfirmedMegolmSession: func() id.SessionID { return f.approved }, CanAlert: func(user string) bool { return user == string(fixtureOther) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestPreparedGoMegolmSendsExactStickyMembershipAndRingWithdrawal(t *testing.T) {
	f := newStickySender(t)
	ctx := context.Background()
	start, err := f.member.Join(ctx)
	if err != nil || start != "$sent1" {
		t.Fatalf("join failed: %v", err)
	}
	if ack, err := f.member.Refresh(ctx); err != nil || ack != "$sent2" {
		t.Fatal("refresh did not use same membership")
	}
	if _, err = f.member.Notify(ctx, "@unexpected:example.invalid", true, func() bool { return true }); !errors.Is(err, focus.ErrStalePublication) {
		t.Fatal("unauthorized alert not rejected")
	}
	if id, err := f.member.Notify(ctx, string(fixtureOther), true, func() bool { return true }); err != nil || id != "$sent3" {
		t.Fatalf("direct ring was not encrypted: %v", err)
	}
	f.current = false
	if err = f.member.WithdrawRing(ctx); err != nil {
		t.Fatal(err)
	}
	if err = f.member.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if len(f.bodies) != 5 {
		t.Fatalf("got %d events", len(f.bodies))
	}
	for _, i := range []int{0, 1, 4} {
		seen := f.bodies[i]
		if seen.Kind != membership.UnstableMember || seen.Duration != "300000" || string(seen.Content["msc4354_sticky_key"]) != fmt.Sprintf("%q", f.member.scope.Owner.Member) {
			t.Fatalf("incorrect sticky member lifetime or identity at %d", i)
		}
	}
	ring := f.bodies[2]
	if ring.Duration != "180000" || ring.Kind != "org.matrix.msc4075.rtc.notification" ||
		string(ring.Content["msc4354_sticky_key"]) != "\"m.call#room\"" ||
		!strings.Contains(string(ring.Content["m.relates_to"]), "$sent2") ||
		!strings.Contains(string(ring.Content["m.mentions"]), string(fixtureOther)) {
		t.Fatal("ring missing exact session relation or recipient")
	}
	if cancel := f.bodies[3]; cancel.Duration != ring.Duration || len(cancel.Content) != 1 ||
		string(cancel.Content["msc4354_sticky_key"]) != string(ring.Content["msc4354_sticky_key"]) {
		t.Fatal("withdrawal did not replace exact invite key")
	}
	if _, _, live := f.member.Latest(); live {
		t.Fatal("left scope is still published")
	}
}

func TestPlainRoomCannotSilentlyReplaceStickyAndUnknownSendNeverReusesMember(t *testing.T) {
	f := newStickySender(t)
	ctx := context.Background()
	f.supported = false
	if _, err := f.member.Join(ctx); !errors.Is(err, focus.ErrStickyUnsupported) || len(f.bodies) != 0 {
		t.Fatal("unsupported sticky route sent an ordinary member event")
	}
	f.supported = true
	f.failSend = true
	if _, err := f.member.Join(ctx); err == nil || len(f.bodies) != 1 {
		t.Fatal("ambiguous join is not tracked")
	}
	f.failSend = false
	if _, err := f.member.Join(ctx); !errors.Is(err, ErrStickyPublicationUnsettled) || len(f.bodies) != 1 {
		t.Fatal("unknown Join retried the same member")
	}
	if err := f.member.Leave(ctx); !errors.Is(err, ErrStickyPublicationUnsettled) || len(f.bodies) != 2 {
		t.Fatal("late possible delivery was claimed as fully withdrawn")
	}
}

func TestGroupVisualNoticeDoesNotSendStickyRingOrTargetRoom(t *testing.T) {
	f := newStickySender(t)
	if _, err := f.member.Join(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.member.Notify(context.Background(), string(fixtureOther), false, func() bool { return true }); err != nil {
		t.Fatal(err)
	}
	got := f.bodies[1]
	if got.Duration != "" || string(got.Content["notification_type"]) != "\"notification\"" || got.Content["msc4354_sticky_key"] != nil ||
		!strings.Contains(string(got.Content["m.mentions"]), "\"room\":false") {
		t.Fatal("group notification incorrectly rang the room")
	}
	if err := f.member.WithdrawRing(context.Background()); err != nil || len(f.bodies) != 2 {
		t.Fatal("group notification tried to withdraw unrelated sticky key")
	}
}
