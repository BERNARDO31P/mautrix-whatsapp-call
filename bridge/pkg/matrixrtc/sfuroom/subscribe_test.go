//go:build livekit_pinned

package sfuroom

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

type inboundTrackFixture struct {
	ssrc    webrtc.SSRC
	codec   webrtc.RTPCodecParameters
	packets []*rtp.Packet
	onRead  func()
}

func (t *inboundTrackFixture) SSRC() webrtc.SSRC                { return t.ssrc }
func (t *inboundTrackFixture) Codec() webrtc.RTPCodecParameters { return t.codec }
func (t *inboundTrackFixture) SetReadDeadline(time.Time) error  { return nil }
func (t *inboundTrackFixture) ReadRTP() (*rtp.Packet, interceptor.Attributes, error) {
	if t.onRead != nil {
		t.onRead()
		t.onRead = nil
	}
	if len(t.packets) == 0 {
		return nil, nil, io.EOF
	}
	pkt := t.packets[0]
	t.packets = t.packets[1:]
	return pkt, nil, nil
}

type inboundPublicationFixture struct {
	role                             livekit.TrackSource
	kind                             livekit.TrackType
	id                               string
	media                            *inboundTrackFixture
	current                          atomic.Bool
	encryption                       atomic.Int32
	subscribeCount, unsubscribeCount atomic.Int32
}

func (p *inboundPublicationFixture) Current() bool { return p.current.Load() }
func (p *inboundPublicationFixture) Envelope() (string, livekit.TrackSource, livekit.TrackType, livekit.Encryption_Type) {
	return p.id, p.role, p.kind, livekit.Encryption_Type(p.encryption.Load())
}
func (p *inboundPublicationFixture) Track() remoteTrack { return p.media }
func (p *inboundPublicationFixture) SetSubscribed(enable bool) error {
	if enable {
		p.subscribeCount.Add(1)
	} else {
		p.unsubscribeCount.Add(1)
	}
	return nil
}

type inboundRoomFixture struct {
	connectionFixture
	expectedIdentity, participant, track string
	pub                                  *inboundPublicationFixture
	absent                               bool
}

func (r *inboundRoomFixture) findPublication(identity, participant, track string) (remotePublication, error) {
	if r.expectedIdentity != identity || r.participant != participant || r.track != track {
		return nil, ErrRemoteTrack
	}
	return r.pub, nil
}
func (r *inboundRoomFixture) SifTrailer() []byte { return []byte{0xf2, 0x48, 0x41, 0x08} }

type receiveFixture struct {
	room     *Room
	scope    *mediakey.Scope
	request  ReceiveRequest
	pub      *inboundPublicationFixture
	original []byte
}

func setupReceive(t *testing.T, codec mediakey.Codec) receiveFixture {
	t.Helper()
	permit, _, expected := permitFixture(t)
	_, owner, _, err := permit.Credentials()
	if err != nil {
		t.Fatal(err)
	}
	local := mediakey.Binding{Room: owner.Room, Slot: owner.Slot, User: owner.User, Device: owner.Device, Member: owner.Member,
		Format: membership.MSC, JoinEpoch: 1, DeviceKind: membership.Decrypted}
	remote := local
	remote.JoinEpoch = 2
	remote.User, remote.Device, remote.Member = "@other:matrix.example.invalid", "REMOTE", "another-join"
	scope, err := mediakey.NewScope(local, 0, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(scope.Close)
	if err = scope.AdmitPeer(remote); err != nil {
		t.Fatal(err)
	}
	tx, err := mediakey.NewScope(remote, 0, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()
	key := bytes.Repeat([]byte{12}, 32)
	pending, err := tx.PrepareLocal(255, key)
	if err != nil {
		t.Fatal(err)
	}
	if err = tx.MarkDistributed(pending); err != nil {
		t.Fatal(err)
	}
	if err = tx.Activate(pending); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]any{"room_id": remote.Room, "member_id": remote.Member, "media_key": map[string]any{
		"index": 255, "key": base64.RawStdEncoding.EncodeToString(key)}})
	incoming, err := mediakey.DecodeInbound(remote, mediakey.Receipt{Type: "m.rtc.encryption_key", Sender: remote.User, Device: remote.Device, Encrypted: true,
		Confirmed: true, JoinEpoch: remote.JoinEpoch, Sequence: 1}, body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = scope.InstallInbound(incoming); err != nil {
		t.Fatal(err)
	}
	enc, err := tx.NewEncoder(codec)
	if err != nil {
		t.Fatal(err)
	}
	original := []byte{0x78, 0x91, 0xaa, 0xbf}
	source, role, kind := Microphone, livekit.TrackSource_MICROPHONE, livekit.TrackType_AUDIO
	cap := webrtc.RTPCodecCapability{MimeType: "audio/opus", ClockRate: 48000}
	payloader := rtp.Payloader(&codecs.OpusPayloader{})
	if codec == mediakey.H264 {
		original = append([]byte{0, 0, 0, 1, 0x65}, bytes.Repeat([]byte{0x37}, 400)...)
		source, role, kind = Camera, livekit.TrackSource_CAMERA, livekit.TrackType_VIDEO
		cap = webrtc.RTPCodecCapability{MimeType: "video/h264", ClockRate: 90000}
		payloader = &codecs.H264Payloader{}
	}
	wire, err := enc.EncryptFrame(original)
	if err != nil {
		t.Fatal(err)
	}
	packetizer := rtp.NewPacketizer(120, 111, 42, payloader, rtp.NewFixedSequencer(20), cap.ClockRate)
	stream := &inboundTrackFixture{ssrc: 42, codec: webrtc.RTPCodecParameters{RTPCodecCapability: cap, PayloadType: 111}}
	if codec == mediakey.Opus {
		// A non-E2EE sample and a different payload type are both skipped
		// without becoming visible to the bridged audio consumer.
		stream.packets = packetizer.Packetize(original, cap.ClockRate/50)
		rogue := packetizer.Packetize(wire, cap.ClockRate/50)
		rogue[0].PayloadType = 19
		stream.packets = append(stream.packets, rogue...)
	}
	stream.packets = append(stream.packets, packetizer.Packetize(wire, cap.ClockRate/50)...)
	p := &inboundPublicationFixture{id: "TR_fixture", role: role, kind: kind, media: stream}
	p.current.Store(true)
	p.encryption.Store(int32(livekit.Encryption_GCM))
	identity, err := mediakey.IdentityMSC4195(remote.User, remote.Member)
	if err != nil {
		t.Fatal(err)
	}
	c := &inboundRoomFixture{connectionFixture: connectionFixture{wanted: expected}, expectedIdentity: identity,
		participant: "PA_fixture", track: p.id, pub: p}
	room, err := connectRoom(context.Background(), permit, func() bool { return true }, func(_ func(bool), _ *egressGate) roomConnection { return c })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(room.Close)
	return receiveFixture{room: room, scope: scope, pub: p, original: original, request: ReceiveRequest{Peer: remote, Flow: focus.MSC4195,
		ParticipantSID: c.participant, TrackSID: p.id, Source: source, Current: func() bool { return true }}}
}

func TestIncomingTrackBoundToMatrixPeerDecryptsRealRTP(t *testing.T) {
	for _, codec := range []mediakey.Codec{mediakey.Opus, mediakey.H264} {
		t.Run(string(codec), func(t *testing.T) {
			f := setupReceive(t, codec)
			sub, err := f.room.SubscribeEncrypted(context.Background(), f.scope, f.request)
			if err != nil || !sub.Live() {
				t.Fatal("verified encrypted track was not subscribed")
			}
			defer sub.Close()
			if _, err = f.room.SubscribeEncrypted(context.Background(), f.scope, f.request); !errors.Is(err, ErrRemoteTrack) || f.pub.subscribeCount.Load() != 1 {
				t.Fatal("duplicate subscription went to SDK")
			}
			frame, err := sub.ReadFrame(context.Background())
			if err != nil || frame.Peer != f.request.Peer || frame.Source != f.request.Source || frame.Codec != codec || !bytes.Equal(frame.Data, f.original) {
				t.Fatalf("unexpected received frame size %d: %v", len(frame.Data), err)
			}
			if err = sub.Close(); err != nil || f.pub.unsubscribeCount.Load() != 1 || sub.Live() {
				t.Fatal("closure did not withdraw subscription")
			}
		})
	}
}

func TestIncomingTrackRejectsMismatchedIdentityRoleAndPlaintextBeforeSubscribe(t *testing.T) {
	for _, why := range []string{"identity", "participant", "track", "role", "encryption"} {
		t.Run(why, func(t *testing.T) {
			f := setupReceive(t, mediakey.Opus)
			switch why {
			case "identity":
				f.request.Flow = focus.LegacyOpenID
			case "participant":
				f.request.ParticipantSID = "different"
			case "track":
				f.request.TrackSID = "different"
			case "role":
				f.request.Source = ScreenAudio
			case "encryption":
				f.pub.encryption.Store(int32(livekit.Encryption_NONE))
			}
			if s, err := f.room.SubscribeEncrypted(context.Background(), f.scope, f.request); s != nil || !errors.Is(err, ErrRemoteTrack) || f.pub.subscribeCount.Load() != 0 {
				t.Fatal("unverified request reached SDK subscriber")
			}
		})
	}
}

func TestTrackAndDeviceRevocationDuringRTPReadNeverDeliverMedia(t *testing.T) {
	for _, why := range []string{"role metadata", "removed publication", "participant epoch"} {
		t.Run(why, func(t *testing.T) {
			f := setupReceive(t, mediakey.Opus)
			f.pub.media.packets = f.pub.media.packets[len(f.pub.media.packets)-1:]
			sub, err := f.room.SubscribeEncrypted(context.Background(), f.scope, f.request)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			f.pub.media.onRead = func() {
				switch why {
				case "role metadata":
					f.pub.encryption.Store(int32(livekit.Encryption_NONE))
				case "removed publication":
					f.pub.current.Store(false)
				case "participant epoch":
					f.scope.RetirePeer(f.request.Peer)
				}
			}
			if frame, err := sub.ReadFrame(context.Background()); len(frame.Data) != 0 || !errors.Is(err, ErrRemoteTrack) || sub.Live() {
				t.Fatal("obsolete subscriptions yielded plaintext")
			}
		})
	}
}

func (r *inboundRoomFixture) inspectPublications(identity string) (string, []remoteAdvertisement, error) {
	if identity != r.expectedIdentity {
		return "", nil, ErrPeerManifest
	}
	if r.absent {
		return "", nil, ErrPeerAbsent
	}
	if r.pub == nil {
		return r.participant, nil, nil
	}
	return r.participant, []remoteAdvertisement{{pub: r.pub}}, nil
}

func TestPeerManifestDistinguishesNoTracksFromUnknownOrUnencryptedTracks(t *testing.T) {
	f := setupReceive(t, mediakey.Opus)
	c := f.room.transport.(*inboundRoomFixture)
	req := ManifestRequest{Peer: f.request.Peer, Flow: f.request.Flow, Current: f.request.Current}
	m, e := f.room.ObservePeerManifest(f.scope, req)
	if e != nil || len(m.Tracks) != 1 || m.Tracks[0].Source != Microphone || m.ParticipantSID != f.request.ParticipantSID {
		t.Fatalf("exact encrypted peer announcement unavailable: %v", e)
	}
	f.pub.encryption.Store(int32(livekit.Encryption_NONE))
	if _, e = f.room.ObservePeerManifest(f.scope, req); !errors.Is(e, ErrPeerManifest) {
		t.Fatal("known plaintext media was mistaken for an approved stream")
	}
	c.pub = nil
	if silent, e := f.room.ObservePeerManifest(f.scope, req); e != nil || silent.ParticipantSID != m.ParticipantSID || len(silent.Tracks) != 0 || silent.Same(m) {
		t.Fatal("present peer without tracks was treated as absent, or as unchanged")
	}
	c.expectedIdentity = "different"
	if _, e = f.room.ObservePeerManifest(f.scope, req); !errors.Is(e, ErrPeerManifest) {
		t.Fatal("unrelated or absent transport identity looked like a muted authorized peer")
	}
}

func (r *inboundRoomFixture) hasExactParticipant(identity string) bool {
	return identity == r.expectedIdentity
}

func TestResolvePeerIdentityCannotCrossTokenRoomAliasOrAdoptAnotherParticipant(t *testing.T) {
	f := setupReceive(t, mediakey.Opus)
	c := f.room.transport.(*inboundRoomFixture)
	approved := focus.AdmittedLiveKit{Modern: true, Legacy: true}
	if flow, e := f.room.ResolvePeerFlow(f.scope, f.request.Peer, approved, f.request.Current); e != nil || flow != focus.MSC4195 {
		t.Fatal(flow, e)
	}
	c.expectedIdentity = mediakey.IdentityLegacy(f.request.Peer.User, f.request.Peer.Device)
	if _, e := f.room.ResolvePeerFlow(f.scope, f.request.Peer, approved, f.request.Current); !errors.Is(e, ErrPeerManifest) {
		t.Fatal("legacy identity in the wrong SFU room was trusted", e)
	}
	c.expectedIdentity = "unknown"
	if _, e := f.room.ResolvePeerFlow(f.scope, f.request.Peer, approved, f.request.Current); !errors.Is(e, ErrPeerManifest) {
		t.Fatal("unspecified third-party SFU participant became the Matrix peer", e)
	}
}

func (r *inboundRoomFixture) exactParticipantSID(identity string) string {
	if r.absent || identity != r.expectedIdentity {
		return ""
	}
	return r.participant
}

func TestPeerManifestAbsenceRequiresCurrentMatrixProofAndNeverRevivesOldSID(t *testing.T) {
	f := setupReceive(t, mediakey.Opus)
	c := f.room.transport.(*inboundRoomFixture)
	var approved atomic.Bool
	approved.Store(true)
	req := ManifestRequest{Peer: f.request.Peer, Flow: f.request.Flow, Current: approved.Load}
	if !f.room.PeerSIDCurrent(f.scope, req, c.participant) {
		t.Fatal("initial SID was not verified")
	}
	c.absent = true
	if _, e := f.room.ObservePeerManifest(f.scope, req); !errors.Is(e, ErrPeerAbsent) || errors.Is(e, ErrPeerManifest) {
		t.Fatal("absence of exactly the approved peer was not distinguished", e)
	}
	if f.room.PeerSIDCurrent(f.scope, req, c.participant) {
		t.Fatal("absent participant stayed authorized")
	}
	approved.Store(false)
	if _, e := f.room.ObservePeerManifest(f.scope, req); !errors.Is(e, ErrPeerManifest) {
		t.Fatal("lost Matrix proof was treated as recoverable absence", e)
	}
	approved.Store(true)
	old := c.participant
	c.participant = "new-participant-sid"
	c.absent = false
	c.pub = nil
	if f.room.PeerSIDCurrent(f.scope, req, old) || !f.room.PeerSIDCurrent(f.scope, req, c.participant) {
		t.Fatal("exact returning identity did not retire the old physical SID")
	}
}
