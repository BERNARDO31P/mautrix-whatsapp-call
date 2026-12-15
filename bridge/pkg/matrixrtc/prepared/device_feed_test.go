//go:build cgo && goolm

package prepared

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func testedDeviceProfile(t *testing.T) (*provisionFixture, *GoDeviceProfile, string) {
	t.Helper()
	root := t.TempDir()
	f := recoveryProvisionFixture(t, false)
	f.deviceMissing, f.applyDevice, f.applyOTKs = true, true, true
	cfg := openEnrollmentSQL(t, filepath.Join(root, "device.sqlite"), f, true)
	t.Cleanup(func() { _ = cfg.DB.RawDB.Close() })
	p, e := PrepareDeviceProfile(context.Background(), f.auth, cfg, f.recovery, 4)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(p.Close)
	return f, p, root
}

func TestGoVerifiedProfileDeviceFeedCommitsActualOlmRoomAndMediaKeys(t *testing.T) {
	f, p, root := testedDeviceProfile(t)
	var claimed id.Curve25519
	for _, b := range f.otkUploads[0] {
		var k struct {
			Key id.Curve25519 `json:"key"`
		}
		if json.Unmarshal(b, &k) != nil {
			t.Fatal("fixture published malformed signed OTK")
		}
		claimed = k.Key
		break
	}
	f.otkCount--
	sender := crypto.NewOlmAccount()
	sign, curve, e := sender.Internal.IdentityKeys()
	if e != nil {
		t.Fatal(e)
	}
	pin := p.Pin()
	asPublic := base64.RawStdEncoding.EncodeToString
	ownSign, ownCurve := id.Ed25519(asPublic(pin.Signing[:])), id.Curve25519(asPublic(pin.Identity[:]))
	remoteSession, e := sender.Internal.NewOutboundSession(ownCurve, claimed)
	if e != nil {
		t.Fatal(e)
	}
	pub := func(s string) [32]byte {
		b, e := base64.RawStdEncoding.DecodeString(s)
		if e != nil || len(b) != 32 {
			t.Fatal("malformed fixture public key")
		}
		return [32]byte(b)
	}
	remoteProof := admission.DeviceProof{User: string(fixtureOther), Device: "REMOTE", Confirmed: true, SigningKey: pub(sign.String()), IdentityKey: pub(curve.String())}
	senderFixture := inboxCryptoFixture{ownPin: pin, ownSign: ownSign, ownCurve: ownCurve, senderCurve: curve, senderSign: sign, senderSession: remoteSession, proof: remoteProof}
	scope, _, remote := testMediaBindings(t, senderFixture, 66)
	room, session, _ := senderFixture.payload(t, fixtureRoom, event.ToDeviceRoomKey.Type, fixtureOther)
	key := bytes.Repeat([]byte{0x39}, 32)
	media := mediaKeyCipher(t, senderFixture, remote, key)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var epoch [16]byte
	epoch[0] = 88
	resolve := func(_ context.Context, u id.UserID, k id.Curve25519) (RoomKeyPermit, error) {
		if u != fixtureOther || k != curve {
			return RoomKeyPermit{}, ErrRoomKeyInbox
		}
		return RoomKeyPermit{Sender: remoteProof, Room: fixtureRoom, Current: func() bool { return true }, Media: &MediaDeliveryPermit{
			Generation: epoch, Binding: remote, Sequence: 1, Scope: scope, Current: func() bool { return ctx.Err() == nil },
		}}, nil
	}
	pump, e := p.OpenDeviceFeed(ctx, ctx, filepath.Join(root, "inbox"), true, resolve, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer pump.Close()
	if another, e := p.OpenDeviceFeed(ctx, ctx, filepath.Join(root, "duplicate"), true, resolve, nil); another != nil || !errors.Is(e, ErrOwnedDeviceFeed) {
		t.Fatal("duplicate to-device cursor owners accepted")
	}
	polls := 0
	f.syncReply = func(r *http.Request) (*http.Response, error) {
		polls++
		var req struct {
			Subscriptions map[string]json.RawMessage `json:"room_subscriptions"`
			Extensions    map[string]json.RawMessage `json:"extensions"`
			Connection    string                     `json:"conn_id"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Subscriptions) != 0 || len(req.Extensions) != 1 || req.Extensions["to_device"] == nil || len(req.Connection) != 16 {
			t.Fatal("verified device pump disclosed room or unrelated extensions")
		}
		var opts struct {
			Since string `json:"since"`
		}
		if json.Unmarshal(req.Extensions["to_device"], &opts) != nil {
			t.Fatal("malformed cursor")
		}
		if polls == 1 && (opts.Since != "" || r.URL.Query().Get("pos") != "") {
			t.Fatal("initial sync acknowledged unprocessed events")
		}
		if polls == 2 && (opts.Since != "42" || r.URL.Query().Get("pos") != "transport-1") {
			t.Fatal("sync did not independently advance both committed cursors")
		}
		out := []json.RawMessage{}
		if polls == 1 {
			out = []json.RawMessage{room, media}
		}
		wire, e := json.Marshal(map[string]any{"pos": "transport-1", "extensions": map[string]any{
			"to_device": map[string]any{"next_batch": "42", "events": out},
		}})
		if e != nil {
			t.Fatal(e)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(wire)))}, nil
	}
	if e = pump.Step(ctx, time.Millisecond); e != nil {
		t.Fatalf("real Olm key page could not commit: %v", e)
	}
	audio, plain := encryptedTestAudio(t, remote, key)
	dec, e := scope.NewDecoder(remote, mediakey.Opus, nil)
	if e != nil {
		t.Fatal(e)
	}
	if decoded, e := dec.DecryptFrame(audio); e != nil || !bytes.Equal(decoded, plain) {
		t.Fatal("actual admitted media key did not reach the call's frame authentication")
	}
	stored, e := p.cfg.store().GetGroupSession(ctx, fixtureRoom, session.ID())
	if e != nil || stored == nil {
		t.Fatal("actual approved room key did not commit")
	}
	if e = pump.Step(ctx, time.Millisecond); e != nil || polls != 2 {
		t.Fatal("cursor was not acknowledged after both keys committed")
	}
	cancel()
	if e = pump.Step(ctx, time.Millisecond); !errors.Is(e, ErrOwnedDeviceFeed) || polls != 2 {
		t.Fatal("expired owner continued acknowledging to-device events")
	}
}

func TestGoVerifiedProfileRoomFeedDoesNotCertifyItsOwnRoster(t *testing.T) {
	f, p, _ := testedDeviceProfile(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	initial, _ := roomDeltaFixture(t, time.Now(), id.UserID(p.pin.User))
	calls := 0
	f.syncReply = func(r *http.Request) (*http.Response, error) {
		calls++
		var req struct {
			Subscriptions map[string]json.RawMessage `json:"room_subscriptions"`
			Extensions    map[string]json.RawMessage `json:"extensions"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Subscriptions) != 1 || req.Subscriptions[string(fixtureRoom)] == nil ||
			len(req.Extensions) != 1 || req.Extensions["to_device"] != nil {
			t.Fatal("verified room feed fetched an unrelated room or inbox")
		}
		if calls > 1 {
			if r.URL.Query().Get("pos") != "room-pos0" {
				t.Fatal("room position was not pipelined")
			}
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		out, e := json.Marshal(map[string]any{"pos": "room-pos0", "rooms": map[string]any{string(fixtureRoom): map[string]any{"initial": true, "required_state": initial.State}},
			"extensions": map[string]any{"org.matrix.msc4354.sticky_events": map[string]any{"rooms": map[string]any{string(fixtureRoom): map[string]any{"events": []any{}}}}}})
		if e != nil {
			t.Fatal(e)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(out)))}, nil
	}
	watch := make(chan RoomObservation, 1)
	done := make(chan error, 1)
	go func() {
		done <- p.RunRoomFeed(ctx, fixtureRoom, 92, true, func() bool { return ctx.Err() == nil }, func(o RoomObservation) error { watch <- o; return nil })
	}()
	var provider RoomObservation
	select {
	case provider = <-watch:
	case e := <-done:
		t.Fatalf("room feed didn't open: %v", e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for {
		if window, e := provider.Snapshot(time.Now(), true); e == nil && window.RoomJoined && window.StateLive {
			// The fixture explicitly supplies an independent local witness,
			// not a proof that Synapse delivered every membership.
			if unauth, e := provider.Snapshot(time.Now(), false); !errors.Is(e, ErrRoomViewUnavailable) || !unauth.Interrupted {
				t.Fatal("room feed manufactured its own independent witness")
			}
			break
		}
		select {
		case e := <-done:
			t.Fatalf("room feed ended before healthy local snapshot: %v", e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	if e := <-done; e == nil {
		t.Fatal("cancellation returned a live receipt")
	}
	if view, e := provider.Snapshot(time.Now(), true); !view.Interrupted || !errors.Is(e, ErrRoomViewUnavailable) {
		t.Fatal("room observation outlived its verified transport generation")
	}
}
