//go:build livekit_pinned

package sfuroom

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
)

var (
	ErrRemoteTrack      = errors.New("unverified or obsolete MatrixRTC remote track")
	ErrRemoteReadWindow = errors.New("no authenticated MatrixRTC frame arrived during the read window")
)

const maxRemoteTracks = 128

type remoteTrack interface {
	SSRC() webrtc.SSRC
	Codec() webrtc.RTPCodecParameters
	ReadRTP() (*rtp.Packet, interceptor.Attributes, error)
	SetReadDeadline(time.Time) error
}

type remotePublication interface {
	Current() bool
	Envelope() (string, livekit.TrackSource, livekit.TrackType, livekit.Encryption_Type)
	Track() remoteTrack
	SetSubscribed(bool) error
}

type receiveConnection interface {
	findPublication(identity, participantSID, trackSID string) (remotePublication, error)
	SifTrailer() []byte
}

type sdkPublication struct {
	room                               *lksdk.Room
	participant                        *lksdk.RemoteParticipant
	publication                        *lksdk.RemoteTrackPublication
	identity, participantSID, trackSID string
}

func (c liveKitConnection) findPublication(identity, participantSID, trackSID string) (remotePublication, error) {
	p := c.GetParticipantByIdentity(identity)
	if p == nil || p.SID() != participantSID {
		return nil, ErrRemoteTrack
	}
	publication := p.PublicationBySID(trackSID)
	if publication != nil {
		return sdkPublication{c.Room, p, publication, identity, participantSID, trackSID}, nil
	}
	return nil, ErrRemoteTrack
}

func (p sdkPublication) Current() bool {
	if p.room.GetParticipantByIdentity(p.identity) != p.participant || p.participant.SID() != p.participantSID {
		return false
	}
	return p.participant.PublicationBySID(p.trackSID) == p.publication && p.publication.SID() == p.trackSID
}
func (p sdkPublication) Envelope() (string, livekit.TrackSource, livekit.TrackType, livekit.Encryption_Type) {
	return p.publication.CurrentTrackEnvelope()
}
func (p sdkPublication) Track() remoteTrack {
	if t := p.publication.TrackRemote(); t != nil {
		return t
	}
	return nil
}
func (p sdkPublication) SetSubscribed(enable bool) error { return p.publication.SetSubscribed(enable) }
func (p sdkPublication) requestKeyFrame(ssrc webrtc.SSRC) {
	p.participant.WritePLI(ssrc)
}

func (p sdkPublication) orientationExtensionID() uint8 {
	receiver := p.publication.Receiver()
	if receiver == nil {
		return 0
	}
	for _, h := range receiver.GetParameters().HeaderExtensions {
		if h.URI == "urn:3gpp:video-orientation" && h.ID > 0 && h.ID <= 255 {
			return uint8(h.ID)
		}
	}
	return 0
}

type ReceiveRequest struct {
	Peer mediakey.Binding
	// Flow maps this participant's actually selected transport identity. It
	// must come from a verified Matrix membership, not SFU metadata.
	Flow                     focus.Flow
	ParticipantSID, TrackSID string
	Source                   MediaSource
	// Local, nonblocking check of the current Matrix participation and role.
	Current func() bool
}

type ReceivedFrame struct {
	Source        MediaSource
	Peer          mediakey.Binding
	Codec         mediakey.Codec
	RTPTimestamp  uint32
	Discontinuity bool  // The preceding encoded video prediction chain is incomplete.
	Orientation   uint8 // Negotiated display-only CVO clockwise quarter turns.
	Data          []byte
}

type Subscription struct {
	room        *Room
	scope       *mediakey.Scope
	req         ReceiveRequest
	pub         remotePublication
	track       remoteTrack
	assembler   *frameAssembler
	decoder     *mediakey.Decoder
	codec       mediakey.Codec
	payloadType webrtc.PayloadType
	subscribed  bool
	orientation uint8 // protected by readMu
	authGap     bool  // protected by readMu; only meaningful for video
	closed      atomic.Bool
	readMu      sync.Mutex
	closeOnce   sync.Once
	closeErr    error
}

func expectedMediaSource(source MediaSource) (livekit.TrackSource, livekit.TrackType, bool) {
	switch source {
	case Microphone:
		return livekit.TrackSource_MICROPHONE, livekit.TrackType_AUDIO, true
	case Camera:
		return livekit.TrackSource_CAMERA, livekit.TrackType_VIDEO, true
	case ScreenShare:
		return livekit.TrackSource_SCREEN_SHARE, livekit.TrackType_VIDEO, true
	case ScreenAudio:
		return livekit.TrackSource_SCREEN_SHARE_AUDIO, livekit.TrackType_AUDIO, true
	default:
		return 0, 0, false
	}
}

func matchMediaMetadata(pub remotePublication, req ReceiveRequest) bool {
	if pub == nil || !pub.Current() {
		return false
	}
	source, kind, ok := expectedMediaSource(req.Source)
	sid, actualSource, actualType, encrypted := pub.Envelope()
	return ok && sid == req.TrackSID && actualSource == source && actualType == kind && encrypted == livekit.Encryption_GCM
}

func codecForRemote(cap webrtc.RTPCodecCapability, source MediaSource) (mediakey.Codec, error) {
	_, kind, ok := expectedMediaSource(source)
	if !ok {
		return "", ErrRemoteTrack
	}
	switch strings.ToLower(cap.MimeType) {
	case "audio/opus":
		if kind == livekit.TrackType_AUDIO && cap.ClockRate == 48000 {
			return mediakey.Opus, nil
		}
	case "video/h264":
		if kind == livekit.TrackType_VIDEO && cap.ClockRate == 90000 {
			return mediakey.H264, nil
		}
	case "video/vp8":
		if kind == livekit.TrackType_VIDEO && cap.ClockRate == 90000 {
			return mediakey.VP8, nil
		}
	case "video/vp9":
		if kind == livekit.TrackType_VIDEO && cap.ClockRate == 90000 {
			return mediakey.VP9, nil
		}
	}
	return "", ErrRemoteTrack
}

func (s *Subscription) live() bool {
	return s != nil && !s.closed.Load() && s.room.Usable() && s.req.Current != nil && s.req.Current() && s.scope.PeerCurrent(s.req.Peer) && matchMediaMetadata(s.pub, s.req)
}

func (s *Subscription) bound() bool {
	if !s.live() || s.track == nil || s.pub.Track() != s.track || uint32(s.track.SSRC()) != s.assembler.ssrc {
		return false
	}
	cap := s.track.Codec()
	codec, err := codecForRemote(cap.RTPCodecCapability, s.req.Source)
	return err == nil && codec == s.codec && cap.PayloadType == s.payloadType
}

// SubscribeEncrypted authorizes an exact Matrix membership and pinned SFU
// participant/track tuple before changing subscription state. Room joins
// disable automatic subscription. An SFU-supplied identity is not itself a
// Matrix authorization and never substitutes for an active scoped peer.
func (r *Room) SubscribeEncrypted(ctx context.Context, scope *mediakey.Scope, req ReceiveRequest) (*Subscription, error) {
	if ctx == nil || ctx.Err() != nil || !r.Usable() || scope == nil || req.Current == nil || !req.Current() ||
		!scope.MatchesLocal(r.owner.Room, r.owner.Slot, r.owner.User, r.owner.Device, r.owner.Member) || !scope.PeerCurrent(req.Peer) ||
		req.Peer.Room != r.owner.Room || req.Peer.Slot != r.owner.Slot ||
		req.ParticipantSID == "" || req.TrackSID == "" || len(req.ParticipantSID) > 128 || len(req.TrackSID) > 128 {
		return nil, ErrRemoteTrack
	}
	peer := req.Peer
	identity, err := expectedIdentity(focus.Owner{Room: peer.Room, User: peer.User, Device: peer.Device, Slot: peer.Slot, Member: peer.Member}, req.Flow)
	if err != nil {
		return nil, ErrRemoteTrack
	}
	transport, ok := r.transport.(receiveConnection)
	if !ok {
		return nil, ErrRemoteTrack
	}
	publication, err := transport.findPublication(identity.participant, req.ParticipantSID, req.TrackSID)
	if err != nil || !matchMediaMetadata(publication, req) {
		return nil, ErrRemoteTrack
	}
	s := &Subscription{room: r, scope: scope, req: req, pub: publication}
	r.mediaMu.Lock()
	if r.subscribed[req.TrackSID] != nil || len(r.subscribed) >= maxRemoteTracks || !s.live() {
		r.mediaMu.Unlock()
		return nil, ErrRemoteTrack
	}
	if r.subscribed == nil {
		r.subscribed = make(map[string]*Subscription)
	}
	r.subscribed[req.TrackSID] = s
	r.mediaMu.Unlock()
	if err = publication.SetSubscribed(true); err != nil {
		// An ambiguous signalling failure might still have subscribed remotely.
		r.Close()
		_ = s.Close()
		return nil, ErrRemoteTrack
	}
	s.subscribed = true
	ready, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	tick := time.NewTicker(15 * time.Millisecond)
	defer tick.Stop()
	for s.live() && ready.Err() == nil {
		if track := publication.Track(); track != nil {
			negotiated := track.Codec()
			chosen, err := codecForRemote(negotiated.RTPCodecCapability, req.Source)
			if err != nil {
				break
			}
			assembler, err := newFrameAssembler(chosen, uint32(track.SSRC()))
			if err != nil {
				break
			}
			decoder, err := scope.NewDecoder(peer, chosen, transport.SifTrailer())
			if err != nil {
				break
			}
			if ext, ok := publication.(interface{ orientationExtensionID() uint8 }); ok && chosen != mediakey.Opus {
				assembler.orientationID = ext.orientationExtensionID()
			}
			s.assembler, s.decoder, s.track, s.codec, s.payloadType = assembler, decoder, track, chosen, negotiated.PayloadType
			if s.bound() {
				return s, nil
			}
			break
		}
		select {
		case <-ready.Done():
		case <-r.lifetime.Done():
		case <-tick.C:
		}
	}
	if closeErr := s.Close(); closeErr != nil {
		r.Close()
	}
	return nil, ErrRemoteTrack
}

// ReadFrame returns only complete, authenticated encoded media. The caller
// must re-check Live at its own IPC write or decoder boundary before forwarding
// the returned data. No depacketized ciphertext or partial plaintext leaks.
func (s *Subscription) ReadFrame(ctx context.Context) (ReceivedFrame, error) {
	if s == nil || ctx == nil {
		return ReceivedFrame{}, ErrRemoteTrack
	}
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if !s.bound() {
		return ReceivedFrame{}, ErrRemoteTrack
	}
	end := time.Now().Add(250 * time.Millisecond)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(end) {
		end = deadline
	}
	if ext, ok := s.pub.(interface{ orientationExtensionID() uint8 }); ok && s.codec != mediakey.Opus && ext.orientationExtensionID() != s.assembler.orientationID {
		return ReceivedFrame{}, ErrRemoteTrack
	}
	if err := s.track.SetReadDeadline(end); err != nil {
		return ReceivedFrame{}, ErrRemoteTrack
	}
	for s.bound() && ctx.Err() == nil && time.Now().Before(end) {
		p, _, err := s.track.ReadRTP()
		if err != nil {
			if !s.bound() {
				return ReceivedFrame{}, ErrRemoteTrack
			}
			if ctx.Err() != nil {
				return ReceivedFrame{}, ctx.Err()
			}
			if timeout, ok := err.(interface{ Timeout() bool }); ok && timeout.Timeout() {
				return ReceivedFrame{}, ErrRemoteReadWindow
			}
			return ReceivedFrame{}, ErrRemoteTrack
		}
		if !s.bound() {
			return ReceivedFrame{}, ErrRemoteTrack
		}
		if p == nil || p.PayloadType != uint8(s.payloadType) {
			continue
		}
		assembled, err := s.assembler.Push(p)
		if err != nil || assembled == nil {
			continue
		}
		decoded, err := s.decoder.DecryptFrame(assembled.payload)
		if err != nil || len(decoded) == 0 {
			s.authGap = s.codec != mediakey.Opus
			continue
		}
		if ctx.Err() != nil || !s.bound() {
			clear(decoded)
			if ctx.Err() != nil {
				return ReceivedFrame{}, ctx.Err()
			}
			return ReceivedFrame{}, ErrRemoteTrack
		}
		gap := assembled.discontinuity || s.authGap
		s.authGap = false
		if assembled.hasOrientation {
			s.orientation = assembled.orientation
		}
		return ReceivedFrame{Source: s.req.Source, Peer: s.req.Peer, Codec: s.codec, RTPTimestamp: assembled.timestamp, Discontinuity: gap, Orientation: s.orientation, Data: decoded}, nil
	}
	if ctx.Err() != nil {
		return ReceivedFrame{}, ctx.Err()
	}
	if !s.bound() {
		return ReceivedFrame{}, ErrRemoteTrack
	}
	return ReceivedFrame{}, ErrRemoteReadWindow
}

func (s *Subscription) Live() bool { return s != nil && s.bound() }

// RequestKeyFrame sends feedback only to the still-selected authenticated
// video track's actual SSRC. The call actor owns feedback rate limits.
func (s *Subscription) RequestKeyFrame() error {
	if !s.Live() || s.codec == mediakey.Opus {
		return ErrRemoteTrack
	}
	p, ok := s.pub.(interface{ requestKeyFrame(webrtc.SSRC) })
	if !ok || !s.bound() {
		return ErrRemoteTrack
	}
	p.requestKeyFrame(webrtc.SSRC(s.assembler.ssrc))
	return nil
}

func (s *Subscription) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		if s.track != nil {
			_ = s.track.SetReadDeadline(time.Now())
		}
		if s.subscribed && s.room.transportLive() {
			if err := s.pub.SetSubscribed(false); err != nil {
				s.closeErr = ErrRemoteTrack
			}
		}
		s.room.mediaMu.Lock()
		if s.room.subscribed[s.req.TrackSID] == s {
			delete(s.room.subscribed, s.req.TrackSID)
		}
		s.room.mediaMu.Unlock()
		if s.closeErr != nil {
			s.room.Close()
		}
	})
	return s.closeErr
}

// Trailer copies live metadata on invitation; a later track revision cannot
// replace the marker in a bound session.
func (c liveKitConnection) SifTrailer() []byte { return bytes.Clone(c.Room.SifTrailer()) }
