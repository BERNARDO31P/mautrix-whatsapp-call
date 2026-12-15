//go:build livekit_pinned

package sfuroom

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
)

var (
	ErrEncryptedPublication = errors.New("MatrixRTC encrypted track publication failed")
	ErrTrackNotReady        = errors.New("MatrixRTC media track is not bound")
)

type MediaSource uint8

const (
	Microphone MediaSource = iota + 1
	Camera
	ScreenShare
	ScreenAudio
)

type publishConnection interface {
	publishEncrypted(*lksdk.LocalTrack, *lksdk.TrackPublicationOptions) (string, error)
	removeTrack(string) error
}

func (c liveKitConnection) publishEncrypted(t *lksdk.LocalTrack, options *lksdk.TrackPublicationOptions) (string, error) {
	p, err := c.LocalParticipant.PublishTrack(t, options)
	if err != nil || p == nil {
		return "", ErrEncryptedPublication
	}
	return p.SID(), nil
}

func (c liveKitConnection) removeTrack(sid string) error {
	return c.LocalParticipant.UnpublishTrack(sid)
}

func (c liveKitConnection) muteTrack(sid string, track *lksdk.LocalTrack) error {
	for _, pub := range c.LocalParticipant.TrackPublications() {
		if own, ok := pub.(*lksdk.LocalTrackPublication); ok && own.SID() == sid && own.TrackLocal() == track {
			return own.MuteChecked()
		}
	}
	return ErrEncryptedPublication
}

type PublishOptions struct {
	Source        MediaSource
	Width, Height int
	Stereo        bool
	// RequestKeyFrame is called by the SDK's RTCP loop. It must only
	// signal the call actor, never block or reenter the publisher.
	RequestKeyFrame func()
	// Current is the independently revocable source/role generation. When
	// supplied it also fences RTP retransmits below the track writer.
	Current func() bool
}

func configuration(o PublishOptions) (webrtc.RTPCodecCapability, mediakey.Codec, lksdk.TrackPublicationOptions, error) {
	out := lksdk.TrackPublicationOptions{Encryption: livekit.Encryption_GCM}
	switch o.Source {
	case Microphone, ScreenAudio:
		if o.Width != 0 || o.Height != 0 {
			return webrtc.RTPCodecCapability{}, "", out, ErrEncryptedPublication
		}
		out.Source = livekit.TrackSource_MICROPHONE
		out.Name = "microphone"
		if o.Source == ScreenAudio {
			out.Source = livekit.TrackSource_SCREEN_SHARE_AUDIO
			out.Name = "screen-audio"
		}
		out.Stereo = o.Stereo
		return webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}, "opus", out, nil
	case Camera, ScreenShare:
		if o.Stereo || o.Width <= 0 || o.Height <= 0 || o.Width > 8192 || o.Height > 8192 {
			return webrtc.RTPCodecCapability{}, "", out, ErrEncryptedPublication
		}
		out.Source = livekit.TrackSource_CAMERA
		out.Name = "camera"
		if o.Source == ScreenShare {
			out.Source = livekit.TrackSource_SCREEN_SHARE
			out.Name = "screen-share"
		}
		out.VideoWidth, out.VideoHeight = o.Width, o.Height
		return webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH264, ClockRate: 90000, SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
			RTCPFeedback: []webrtc.RTCPFeedback{{Type: "nack"}, {Type: "nack", Parameter: "pli"}, {Type: "ccm", Parameter: "fir"}}}, "h264", out, nil
	default:
		return webrtc.RTPCodecCapability{}, "", out, ErrEncryptedPublication
	}
}

// Publisher is permanently tied to a room and one activated key epoch.
// It exposes samples only, never the SDK RTP writer or plaintext bypass.
type Publisher struct {
	room           *Room
	owner          publishConnection
	permit         *senderPermit
	muted          atomic.Bool
	track          *lksdk.LocalTrack
	source         MediaSource
	codec          mediakey.Codec
	sid            string
	writeMu        sync.Mutex
	mediaClockMode uint8
	timedOrigin    uint32
	timedLast      uint64
	closeOnce      sync.Once
	closeErr       error
}

// PublishEncrypted creates a stock LiveKit encrypted GCM publication. The
// caller supplies already encoded Opus or H.264 samples. Changes to the local
// sender key or the call scope permanently block this track's queued RTP.
func (r *Room) PublishEncrypted(scope *mediakey.Scope, o PublishOptions) (*Publisher, error) {
	if !r.Usable() || scope == nil || r.egress == nil || o.Current != nil && !o.Current() ||
		!scope.MatchesLocal(r.owner.Room, r.owner.Slot, r.owner.User, r.owner.Device, r.owner.Member) {
		return nil, ErrEncryptedPublication
	}
	transport, ok := r.transport.(publishConnection)
	if !ok {
		return nil, ErrEncryptedPublication
	}
	codec, kind, publication, err := configuration(o)
	if err != nil {
		return nil, err
	}
	epoch, err := scope.CurrentOutbound()
	if err != nil {
		return nil, err
	}
	encoder, err := epoch.NewEncoder(kind)
	if err != nil {
		return nil, err
	}
	p := &Publisher{room: r, owner: transport, source: o.Source, codec: kind}
	permit := r.egress.permit(func() bool { return !p.muted.Load() && r.Usable() && epoch.Live() && (o.Current == nil || o.Current()) })
	p.permit = permit
	r.mediaMu.Lock()
	if r.published[o.Source] != nil || !r.Usable() {
		r.mediaMu.Unlock()
		permit.retire()
		return nil, ErrEncryptedPublication
	}
	if r.published == nil {
		r.published = make(map[MediaSource]*Publisher)
	}
	r.published[o.Source] = p
	r.mediaMu.Unlock()
	defer func() {
		if err != nil {
			_ = p.Close()
		}
	}()

	t, err := lksdk.NewLocalTrack(codec, lksdk.WithFrameEncryptor(encoder),
		lksdk.WithLocalTrackBindingFence(permit.bind, func(webrtc.TrackLocalContext) { permit.retire() }),
		lksdk.WithRTCPHandler(func(packet rtcp.Packet) {
			if o.RequestKeyFrame == nil || kind != mediakey.H264 || !permit.live() {
				return
			}
			switch packet.(type) {
			case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
				o.RequestKeyFrame()
			}
		}),
	)
	if err != nil {
		return nil, ErrEncryptedPublication
	}
	p.track = t
	if !permit.live() {
		err = ErrEgressRevoked
		return nil, err
	}
	p.sid, err = transport.publishEncrypted(t, &publication)
	if err != nil || p.sid == "" {
		// A signaling timeout may have created a remote publication without
		// returning its SID. Do not leave that room active.
		r.Close()
		err = ErrEncryptedPublication
		return nil, err
	}
	if !permit.live() {
		err = ErrEgressRevoked
		return nil, err
	}
	return p, nil
}

func (p *Publisher) Ready() bool {
	return p != nil && p.track != nil && p.permit.live() && p.track.IsBound()
}

// MutePermanently disables this publication at the final RTP/NACK fence
// before signalling. Unmute starts a new scoped track; it never reopens
// this track's old encrypted retransmission cache.
func (p *Publisher) MutePermanently() error {
	if p == nil || p.track == nil || p.source != Microphone {
		return ErrEncryptedPublication
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if p.muted.Load() {
		return ErrEgressRevoked
	}
	if !p.permit.live() {
		return ErrEgressRevoked
	}
	p.muted.Store(true)
	muter, ok := p.owner.(interface {
		muteTrack(string, *lksdk.LocalTrack) error
	})
	if !ok || muter.muteTrack(p.sid, p.track) != nil {
		// Local media are stopped, but no remote mute state is claimed.
		return ErrEncryptedPublication
	}
	return nil
}

func (p *Publisher) WriteSample(encoded []byte, duration time.Duration, audioLevel *uint8) error {
	return p.WriteSampleIfCurrent(encoded, duration, audioLevel, nil)
}

// WriteSampleIfCurrent rechecks a frame-specific guard after entering the
// track writer. Publication and source generation are separately checked on
// every RTP write, including retransmissions.
func (p *Publisher) WriteSampleIfCurrent(encoded []byte, duration time.Duration, audioLevel *uint8, current func() bool) error {
	return p.writeSample(encoded, duration, audioLevel, current, nil)
}

// WriteTimedVideo preserves the source's unwrapped 90 kHz clock on the
// negotiated video track, without shifting variable-duration intervals onto
// the wrong frame. This cannot be mixed with duration-only media on a track.
func (p *Publisher) WriteTimedVideo(encoded []byte, ticks uint64, current func() bool) error {
	if p == nil || p.codec != mediakey.H264 || current == nil {
		return ErrEncryptedPublication
	}
	return p.writeSample(encoded, time.Second/30, nil, current, &ticks)
}

// WriteTimedOpus preserves a participant microphone's actual 48 kHz
// RTP clock, including discontinuous PCM after packet loss or mute.
func (p *Publisher) WriteTimedOpus(encoded []byte, ticks uint64, duration time.Duration, current func() bool) error {
	if p == nil || p.codec != mediakey.Opus || current == nil {
		return ErrEncryptedPublication
	}
	return p.writeSample(encoded, duration, nil, current, &ticks)
}

func (p *Publisher) writeSample(encoded []byte, duration time.Duration, audioLevel *uint8, current func() bool, ticks *uint64) error {
	if p == nil || p.track == nil || !p.permit.live() {
		return ErrEgressRevoked
	}
	if len(encoded) == 0 {
		return nil
	}
	if len(encoded) > 8*1024*1024 {
		return ErrEncryptedPublication
	}
	if p.codec == mediakey.Opus {
		switch duration {
		case 2500 * time.Microsecond, 5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 60 * time.Millisecond:
		default:
			return ErrEncryptedPublication
		}
		if audioLevel != nil && *audioLevel > 127 {
			return ErrEncryptedPublication
		}
	} else if duration < time.Microsecond || duration > time.Second || audioLevel != nil {
		return ErrEncryptedPublication
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if !p.permit.live() || current != nil && !current() {
		return ErrEgressRevoked
	}
	if !p.track.IsBound() {
		return ErrTrackNotReady
	}
	options := lksdk.SampleWriteOptions{AudioLevel: audioLevel}
	if ticks != nil {
		rate := uint64(90000)
		if p.codec == mediakey.Opus {
			rate = 48000
		}
		if p.mediaClockMode == 1 || *ticks > 1<<33-1 ||
			(p.mediaClockMode == 2 && (*ticks <= p.timedLast || *ticks-p.timedLast > rate*2)) {
			return ErrEncryptedPublication
		}
		if p.mediaClockMode == 0 {
			var seed [4]byte
			if _, err := rand.Read(seed[:]); err != nil {
				return ErrEncryptedPublication
			}
			p.timedOrigin = binary.BigEndian.Uint32(seed[:]) - uint32(*ticks)
		} else if p.codec != mediakey.Opus {
			duration = time.Duration(*ticks-p.timedLast) * time.Second / time.Duration(rate)
		}
		ts := p.timedOrigin + uint32(*ticks)
		options.OutboundRTPTimestamp = &ts
		p.mediaClockMode, p.timedLast = 2, *ticks
	} else {
		if p.mediaClockMode == 2 {
			return ErrEncryptedPublication
		}
		p.mediaClockMode = 1
	}
	return p.track.WriteSample(media.Sample{Data: encoded, Duration: duration}, &options)
}

func (p *Publisher) Close() error {
	if p == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		p.permit.retire()
		if p.track != nil {
			if err := p.track.Close(); err != nil {
				p.closeErr = ErrEncryptedPublication
			}
		}
		if p.sid != "" && p.room.transportLive() {
			if err := p.owner.removeTrack(p.sid); err != nil {
				p.closeErr = ErrEncryptedPublication
			}
		}
		p.room.mediaMu.Lock()
		if p.room.published[p.source] == p {
			delete(p.room.published, p.source)
		}
		p.room.mediaMu.Unlock()
	})
	return p.closeErr
}
