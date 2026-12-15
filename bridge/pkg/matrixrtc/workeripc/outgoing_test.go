package workeripc

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/replay"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/crypto/canonicaljson"
)

type signedDeviceFixture struct {
	request    rtcwire.Message
	response   []byte
	local      trust.ValidatedDevice
	visits     int
	afterQuery func()
}

func (s *signedDeviceFixture) QueryDeviceKeys(_ context.Context, user string) ([]byte, error) {
	if user != s.request.ExpectedUserMXID {
		return nil, trust.ErrUntrusted
	}
	s.visits++
	if s.afterQuery != nil {
		s.afterQuery()
	}
	return s.response, nil
}

func (s *signedDeviceFixture) ReadValidatedDevice(_ context.Context, user, device string) (trust.ValidatedDevice, error) {
	if user != s.local.User || device != s.local.Device {
		return trust.ValidatedDevice{}, trust.ErrUntrusted
	}
	return s.local, nil
}

func signedOutgoing(t *testing.T) *signedDeviceFixture {
	t.Helper()
	req := request("outgoing", "fixture-dial")
	req.MemberEvent, req.MemberJoinID, req.Intent = "$pinned", "join", "auto"
	key := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	req.ExpectedSigningKey = base64.RawStdEncoding.EncodeToString(key.Public().(ed25519.PublicKey))
	req.ExpectedIdentityKey = base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32))
	obj := map[string]any{"user_id": req.ExpectedUserMXID, "device_id": req.ExpectedDevice, "keys": map[string]string{
		"ed25519:" + req.ExpectedDevice: req.ExpectedSigningKey, "curve25519:" + req.ExpectedDevice: req.ExpectedIdentityKey}}
	body, err := canonicaljson.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	obj["signatures"] = map[string]map[string]string{req.ExpectedUserMXID: {
		"ed25519:" + req.ExpectedDevice: base64.RawStdEncoding.EncodeToString(ed25519.Sign(key, body))}}
	local, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := json.Marshal(map[string]any{"device_keys": map[string]map[string]json.RawMessage{
		req.ExpectedUserMXID: {req.ExpectedDevice: local}}})
	if err != nil {
		t.Fatal(err)
	}
	return &signedDeviceFixture{request: req, response: reply, local: trust.ValidatedDevice{
		User: req.ExpectedUserMXID, Device: req.ExpectedDevice, SignedDevice: local, DirectlyVerified: true}}
}

type replayWithHook struct {
	*replay.Store
	beforeReturn func()
}

func (r replayWithHook) Register(ctx context.Context, login, call string) (bool, error) {
	ok, err := r.Store.Register(ctx, login, call)
	r.beforeReturn()
	return ok, err
}

func dialFixture(t *testing.T) (*signedDeviceFixture, OutgoingSetup) {
	t.Helper()
	f := signedOutgoing(t)
	req := f.request
	gate, err := admission.New(admission.Config{Room: req.RoomID, Slot: req.SlotID, Format: membership.MSC,
		ControllerUser: req.GhostMXID, ControllerDevice: "GHOST", RemoteUser: req.ExpectedUserMXID, RemoteDevice: req.ExpectedDevice, FeedEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Observe(admission.Views{
		Epoch: 1, Revision: 1, ExpiresAt: time.Now().Add(time.Minute), PrimarySeeded: true, AlternateSeeded: true, PrimaryLive: true, AlternateLive: true,
		RoomJoined: true, RoomEncrypted: true, SlotOpenForPerMemberCall: true, Primary: []membership.Candidate{
			{Room: req.RoomID, Slot: req.SlotID, Sender: req.ExpectedUserMXID, Device: req.ExpectedDevice,
				EventID: req.MemberEvent, MemberID: req.MemberJoinID, Application: "m.call", DeviceKind: membership.Decrypted, Intent: json.RawMessage(`"m.audio"`)}}}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	r, err := replay.OpenExisting(dir, replay.DefaultRetention)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return f, OutgoingSetup{Gate: gate, DeviceQuery: f, ValidatedDevices: f, Replay: r, Current: func() bool { return true }}
}

func TestVerifiedOutgoingAdmissionWritesOneAudioDialWithExistingWire(t *testing.T) {
	f, s := dialFixture(t)
	handler := backend{ready: func() bool { return false }, handle: func(ctx context.Context, req rtcwire.Message, peer *rtcwire.Peer) error {
		dial, err := s.Prepare(ctx, req)
		if err != nil {
			return err
		}
		seen, err := s.Replay.Contains(req.LoginID, req.CallID)
		if err != nil || !seen {
			return errors.New("dial had no durable replay barrier")
		}
		if err = dial.WriteDial(ctx, peer); err != nil {
			return err
		}
		return dial.WriteDial(ctx, peer)
	}}
	m, err, server := exchange(t, Frontend{CallsEnabled: true, Backend: handler}, f.request)
	if err != nil || !errors.Is(server, ErrReplayed) || m.Type != "dial" || m.CallID != f.request.CallID ||
		m.Video || m.Intent != "audio" || f.visits != 1 {
		t.Fatalf("unexpected dial %v %v %v", m, err, server)
	}
	if _, err = s.Prepare(context.Background(), f.request); !errors.Is(err, ErrReplayed) || f.visits != 1 {
		t.Fatal("replayed call ran fresh query")
	}
}

func TestOutgoingRevocationDuringKeyQueryOrReplayPersistence(t *testing.T) {
	for _, when := range []string{"query", "replay"} {
		t.Run(when, func(t *testing.T) {
			f, s := dialFixture(t)
			if when == "query" {
				f.afterQuery = s.Gate.Invalidate
			} else {
				s.Replay = replayWithHook{s.Replay.(*replay.Store), s.Gate.Invalidate}
			}
			if _, err := s.Prepare(context.Background(), f.request); !(errors.Is(err, ErrDialFence) || errors.Is(err, admission.ErrNoLiveViews)) {
				t.Fatalf("accepted revoked membership: %v", err)
			}
			seen, err := s.Replay.Contains(f.request.LoginID, f.request.CallID)
			if err != nil || seen != (when == "replay") {
				t.Fatalf("replay marker state must follow barrier commit: %v %v", seen, err)
			}
		})
	}
}

func TestOutgoingRejectsWrongGateDeviceAndUnavailableVideoBeforeReplay(t *testing.T) {
	for _, which := range []string{"room", "device keys", "video"} {
		t.Run(which, func(t *testing.T) {
			f, s := dialFixture(t)
			m := f.request
			switch which {
			case "room":
				m.RoomID = "!other:example.invalid"
			case "device keys":
				m.ExpectedIdentityKey = m.ExpectedSigningKey
			case "video":
				m.Intent = "video"
			}
			if _, err := s.Prepare(context.Background(), m); err == nil {
				t.Fatal("request was not rejected")
			}
			seen, err := s.Replay.Contains(m.LoginID, m.CallID)
			if err != nil || seen {
				t.Fatal("unadmitted request consumed replay marker")
			}
		})
	}
}

func TestOutgoingRevocationAndParentCancelAtIPCWrite(t *testing.T) {
	for _, which := range []string{"roster", "parent"} {
		t.Run(which, func(t *testing.T) {
			f, s := dialFixture(t)
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			prepared, err := s.Prepare(parent, f.request)
			if err != nil {
				t.Fatal(err)
			}
			if which == "roster" {
				s.Gate.Invalidate()
			} else {
				cancel()
			}
			left, right := net.Pipe()
			defer left.Close()
			defer right.Close()
			err = prepared.WriteDial(context.Background(), rtcwire.NewPeer(left, left))
			if !errors.Is(err, ErrDialFence) && !errors.Is(err, context.Canceled) {
				t.Fatalf("wire did not deny obsolete dial: %v", err)
			}
		})
	}
}
