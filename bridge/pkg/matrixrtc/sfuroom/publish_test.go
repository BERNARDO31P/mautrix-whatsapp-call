//go:build livekit_pinned

package sfuroom

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

type fakeMediaConnection struct {
	connectionFixture
	egress     *egressGate
	streams    map[string]*testRTPStream
	encryption livekit.Encryption_Type
	source     livekit.TrackSource
	fail       bool
	sends      [][]byte
	timestamps []uint32
	removed    atomic.Int32
	muteCalls  atomic.Int32
	muteFail   bool
}

type testRTPStream struct {
	writer interceptor.RTPWriter
	track  *lksdk.LocalTrack
	ctx    trackContextFixture
}

func (s *testRTPStream) WriteRTP(h *rtp.Header, b []byte) (int, error) {
	return s.writer.Write(h, b, nil)
}
func (s *testRTPStream) Write([]byte) (int, error) { return 0, errors.New("expected packetized RTP") }
func (c *fakeMediaConnection) publishEncrypted(track *lksdk.LocalTrack, opt *lksdk.TrackPublicationOptions) (string, error) {
	if c.streams == nil {
		c.streams = map[string]*testRTPStream{}
	}
	c.encryption = opt.Encryption
	c.source = opt.Source
	if c.fail {
		return "", errors.New("synthetic missing track ack")
	}
	w := &testRTPStream{track: track}
	ssrc := uint32(24 + len(c.streams))
	w.ctx = trackContextFixture{name: track.ID(), ssrc: webrtc.SSRC(ssrc), writer: w, codec: track.Codec()}
	if _, err := track.Bind(w.ctx); err != nil {
		return "", err
	}
	final, _ := c.egress.NewInterceptor("test-pion")
	w.writer = final.BindLocalStream(&interceptor.StreamInfo{ID: track.ID(), SSRC: ssrc}, interceptor.RTPWriterFunc(func(h *rtp.Header, p []byte, _ interceptor.Attributes) (int, error) {
		c.sends = append(c.sends, bytes.Clone(p))
		c.timestamps = append(c.timestamps, h.Timestamp)
		return len(p), nil
	}))
	c.streams[track.ID()] = w
	return track.ID(), nil
}
func (c *fakeMediaConnection) muteTrack(id string, track *lksdk.LocalTrack) error {
	c.muteCalls.Add(1)
	if s := c.streams[id]; s == nil || s.track != track || c.muteFail {
		return ErrEncryptedPublication
	}
	return nil
}

func (c *fakeMediaConnection) removeTrack(id string) error {
	s := c.streams[id]
	if s == nil {
		return ErrEncryptedPublication
	}
	c.removed.Add(1)
	return s.track.Unbind(s.ctx)
}

func TestH264PublicationSignalsGCMAndPacketizesCiphertext(t *testing.T) {
	permit, _, expected := permitFixture(t)
	_, owner, _, err := permit.Credentials()
	if err != nil {
		t.Fatal(err)
	}
	conn := &fakeMediaConnection{connectionFixture: connectionFixture{wanted: expected}}
	room, err := connectRoom(context.Background(), permit, func() bool { return true }, func(_ func(bool), e *egressGate) roomConnection { conn.egress = e; return conn })
	if err != nil {
		t.Fatal(err)
	}
	defer room.Close()
	local := mediakey.Binding{Room: owner.Room, Slot: owner.Slot, User: owner.User, Device: owner.Device, Member: owner.Member,
		Format: membership.MSC, JoinEpoch: 1, DeviceKind: membership.Decrypted}
	scope, err := mediakey.NewScope(local, 0, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Close()
	key, err := scope.PrepareLocal(128, bytes.Repeat([]byte{18}, 32))
	if err != nil {
		t.Fatal(err)
	}
	if err = scope.MarkDistributed(key); err != nil {
		t.Fatal(err)
	}
	if err = scope.Activate(key); err != nil {
		t.Fatal(err)
	}
	var videoCurrent atomic.Bool
	videoCurrent.Store(true)
	video, err := room.PublishEncrypted(scope, PublishOptions{Source: ScreenShare, Width: 1280, Height: 720, Current: videoCurrent.Load})
	if err != nil || conn.encryption != livekit.Encryption_GCM || conn.source != livekit.TrackSource_SCREEN_SHARE {
		t.Fatal("wrong screen track metadata")
	}
	defer video.Close()
	frame := append([]byte{0, 0, 0, 1, 0x65}, bytes.Repeat([]byte{0x37}, 2400)...)
	if err = video.WriteTimedVideo(frame, 3901, func() bool { return true }); err != nil || len(conn.sends) < 2 {
		t.Fatalf("video sample did not fragment: %v", err)
	}
	var unpack codecs.H264Packet
	var restored []byte
	for _, payload := range conn.sends {
		piece, err := unpack.Unmarshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		restored = append(restored, piece...)
	}
	if len(restored) <= len(frame) || bytes.Contains(restored, bytes.Repeat([]byte{0x37}, 100)) || restored[len(restored)-1] != 128 {
		t.Fatal("expected encrypted H264 and its selected key index")
	}
	for _, ts := range conn.timestamps {
		if ts != conn.timestamps[0] {
			t.Fatal("one compressed picture used multiple timestamps")
		}
	}
	start := len(conn.sends)
	if err = video.WriteTimedVideo(frame, 6802, func() bool { return true }); err != nil ||
		len(conn.timestamps) <= start || conn.timestamps[start]-conn.timestamps[0] != 2901 {
		t.Fatalf("Go SFU did not preserve the exact variable 90 kHz delta: %v", err)
	}
	start = len(conn.sends)
	if err = video.WriteTimedVideo(frame, 9201, func() bool { return false }); !errors.Is(err, ErrEgressRevoked) || len(conn.sends) != start {
		t.Fatal("stale codec output reached the RTP writer")
	}
	if err = video.WriteSample(frame, 33*time.Millisecond, nil); !errors.Is(err, ErrEncryptedPublication) || len(conn.sends) != start {
		t.Fatal("explicit and implicit clocks mixed on the same video track")
	}
	videoCurrent.Store(false)
	rtpStream := conn.streams[video.sid]
	if _, err = rtpStream.writer.Write(&rtp.Header{Timestamp: conn.timestamps[0]}, []byte{1}, nil); !errors.Is(err, ErrEgressRevoked) || len(conn.sends) != start {
		t.Fatal("old source generation passed the actual egress fence")
	}
	conn.fail = true
	if p, err := room.PublishEncrypted(scope, PublishOptions{Source: Microphone}); p != nil || !errors.Is(err, ErrEncryptedPublication) || room.Usable() {
		t.Fatal("ambiguous publication attempt left an authorized room")
	}
}

func TestGoPublisherActuallyWritesEncryptedOpusAndFencesOldKeys(t *testing.T) {
	permit, _, expected := permitFixture(t)
	token, owner, _, err := permit.Credentials()
	if err != nil || token.JWT == "" {
		t.Fatal("fixture token unavailable")
	}
	conn := &fakeMediaConnection{connectionFixture: connectionFixture{wanted: expected}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	room, err := connectRoom(ctx, permit, func() bool { return true }, func(_ func(bool), e *egressGate) roomConnection { conn.egress = e; return conn })
	if err != nil {
		t.Fatal(err)
	}
	defer room.Close()
	local := mediakey.Binding{Room: owner.Room, Slot: owner.Slot, User: owner.User, Device: owner.Device, Member: owner.Member,
		Format: membership.MSC, JoinEpoch: 1, DeviceKind: membership.Decrypted}
	scope, err := mediakey.NewScope(local, 0, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Close()
	if p, err := room.PublishEncrypted(scope, PublishOptions{Source: Microphone}); p != nil || !errors.Is(err, mediakey.ErrMissingKey) {
		t.Fatal("publication opened before a key was activated")
	}
	material := bytes.Repeat([]byte{18}, 32)
	activate := func(index int) {
		t.Helper()
		key, err := scope.PrepareLocal(index, material)
		if err != nil {
			t.Fatal(err)
		}
		if err = scope.MarkDistributed(key); err != nil {
			t.Fatal(err)
		}
		if err = scope.Activate(key); err != nil {
			t.Fatal(err)
		}
	}
	activate(255)
	p, err := room.PublishEncrypted(scope, PublishOptions{Source: Microphone})
	if err != nil || !p.Ready() || conn.encryption != livekit.Encryption_GCM {
		t.Fatal("track did not have bound encrypted metadata")
	}
	if newer, err := room.PublishEncrypted(scope, PublishOptions{Source: Microphone}); err == nil || newer != nil {
		t.Fatal("duplicate media role allowed")
	}
	frame := []byte{0x78, 1, 2, 3}
	if err = p.WriteSample(frame, 20*time.Millisecond, nil); err != nil || len(conn.sends) != 1 {
		t.Fatalf("protected sample was not sent: %v", err)
	}
	ciphertext := conn.sends[0]
	if bytes.Equal(ciphertext, frame) || ciphertext[len(ciphertext)-1] != 255 {
		t.Fatal("wrong frame key index or plaintext egress")
	}
	// Another participant's key scope recovers this emitted sample exactly.
	receiver := local
	receiver.User, receiver.Member, receiver.Device = "@listen:matrix.example.invalid", "listener", "ELEM"
	other, err := mediakey.NewScope(receiver, 0, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err = other.AdmitPeer(local); err != nil {
		t.Fatal(err)
	}
	keyDoc, _ := json.Marshal(map[string]any{"room_id": local.Room, "member_id": local.Member,
		"media_key": map[string]any{"index": 255, "key": base64.RawStdEncoding.EncodeToString(material)}})
	key, err := mediakey.DecodeInbound(local, mediakey.Receipt{Type: "m.rtc.encryption_key", Sender: local.User, Device: local.Device, Encrypted: true, Confirmed: true,
		JoinEpoch: local.JoinEpoch, Sequence: 1}, keyDoc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = other.InstallInbound(key); err != nil {
		t.Fatal(err)
	}
	decoder, err := other.NewDecoder(local, mediakey.Opus, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decoder.DecryptFrame(ciphertext)
	if err != nil || !bytes.Equal(got, frame) {
		t.Fatal("emitted media did not decrypt to the original sample")
	}
	activate(0)
	if err = p.WriteSample(frame, 20*time.Millisecond, nil); !errors.Is(err, ErrEgressRevoked) {
		t.Fatalf("previous publication used new epoch: %v", err)
	}
	if _, err = conn.streams[p.sid].writer.Write(&rtp.Header{Version: 2, SSRC: uint32(conn.streams[p.sid].ctx.ssrc)}, ciphertext, nil); !errors.Is(err, ErrEgressRevoked) || len(conn.sends) != 1 {
		t.Fatal("already packetized media bypassed the epoch fence")
	}
	if err = p.Close(); err != nil || conn.removed.Load() != 1 {
		t.Fatal("old publication did not retire")
	}
	newer, err := room.PublishEncrypted(scope, PublishOptions{Source: Microphone})
	if err != nil || !newer.Ready() {
		t.Fatal("fresh publication not accepted")
	}
	defer newer.Close()
	if err = newer.WriteSample(frame, 20*time.Millisecond, nil); err != nil || len(conn.sends) != 2 || conn.sends[1][len(conn.sends[1])-1] != 0 {
		t.Fatal("fresh publication did not select new key")
	}
}

func TestScopedMuteNeverReopensOldEncryptedRTPAfterUncertainSignal(t *testing.T) {
	permit, _, expected := permitFixture(t)
	_, owner, _, e := permit.Credentials()
	if e != nil {
		t.Fatal(e)
	}
	conn := &fakeMediaConnection{connectionFixture: connectionFixture{wanted: expected}, muteFail: true}
	r, e := connectRoom(context.Background(), permit, func() bool { return true }, func(_ func(bool), g *egressGate) roomConnection {
		conn.egress = g
		return conn
	})
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	scope, e := mediakey.NewScope(mediakey.Binding{Room: owner.Room, Slot: owner.Slot, User: owner.User, Device: owner.Device, Member: owner.Member,
		Format: membership.MSC, JoinEpoch: 19, DeviceKind: membership.Decrypted}, 0, time.Now)
	if e != nil {
		t.Fatal(e)
	}
	defer scope.Close()
	k, e := scope.PrepareLocal(121, bytes.Repeat([]byte{0x46}, 32))
	if e != nil || scope.MarkDistributed(k) != nil || scope.Activate(k) != nil {
		t.Fatal("fixture key missing")
	}
	p, e := r.PublishEncrypted(scope, PublishOptions{Source: Microphone})
	if e != nil {
		t.Fatal(e)
	}
	frame := []byte{0x78, 0x10, 0x44, 0x30, 0x06}
	if e = p.WriteTimedOpus(frame, 0, 20*time.Millisecond, func() bool { return true }); e != nil || len(conn.sends) != 1 {
		t.Fatalf("fixture did not write encrypted audio: %v", e)
	}
	old := conn.streams[p.sid]
	if e = p.MutePermanently(); !errors.Is(e, ErrEncryptedPublication) || p.Ready() || conn.muteCalls.Load() != 1 {
		t.Fatal("uncertain remote mute was mistaken for acknowledgement")
	}
	if _, e = old.writer.Write(&rtp.Header{SSRC: uint32(old.ctx.ssrc)}, frame, nil); !errors.Is(e, ErrEgressRevoked) || len(conn.sends) != 1 {
		t.Fatal("old track RTP continued after local mute fence")
	}
	if e = p.WriteTimedOpus(frame, 960, 20*time.Millisecond, func() bool { return true }); !errors.Is(e, ErrEgressRevoked) {
		t.Fatal("old microphone could be accidentally reopened")
	}
	if e = p.Close(); e != nil {
		t.Fatal(e)
	}
	conn.muteFail = false
	q, e := r.PublishEncrypted(scope, PublishOptions{Source: Microphone})
	if e != nil {
		t.Fatal(e)
	}
	defer q.Close()
	if e = q.MutePermanently(); e != nil || q.Ready() || conn.muteCalls.Load() != 2 {
		t.Fatalf("empty muted indicator failed: %v", e)
	}
}

func TestInterruptedPublicationTeardownDoesNotSignalRetiredTransport(t *testing.T) {
	permit, _, wanted := permitFixture(t)
	_, owner, _, err := permit.Credentials()
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeMediaConnection{connectionFixture: connectionFixture{wanted: wanted}}
	var retire func(bool)
	r, err := connectRoom(context.Background(), permit, func() bool { return true }, func(cb func(bool), g *egressGate) roomConnection {
		retire = cb
		f.egress = g
		return f
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	scope, err := mediakey.NewScope(mediakey.Binding{Room: owner.Room, Slot: owner.Slot, User: owner.User, Device: owner.Device,
		Member: owner.Member, Format: membership.MSC, JoinEpoch: 1, DeviceKind: membership.Decrypted}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Close()
	change, err := scope.PrepareLocal(0, bytes.Repeat([]byte{8}, 32))
	if err != nil {
		t.Fatal(err)
	}
	if err = scope.MarkDistributed(change); err != nil {
		t.Fatal(err)
	}
	if err = scope.Activate(change); err != nil {
		t.Fatal(err)
	}
	p, err := r.PublishEncrypted(scope, PublishOptions{Source: Microphone})
	if err != nil {
		t.Fatal(err)
	}
	retire(true)
	if err = p.Close(); err != nil || f.removed.Load() != 0 || p.permit.live() || !r.RecoveryEligible() {
		t.Fatalf("old publication was not locally retired without signaling: %v", err)
	}
}
