//go:build livekit_pinned && linux

package workeripc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/video"
)

var (
	ErrVideoGeneration = errors.New("MatrixRTC video is from another source generation")
)

type videoPublisher interface {
	Ready() bool
	WriteTimedVideo([]byte, uint64, func() bool) error
	Close() error
}

type videoSubscriber interface {
	Live() bool
	ReadFrame(context.Context) (sfuroom.ReceivedFrame, error)
	RequestKeyFrame() error
}

var _ videoPublisher = (*sfuroom.Publisher)(nil)
var _ videoSubscriber = (*sfuroom.Subscription)(nil)

// WhatsAppVideoSpec describes one already accepted provider source. For a
// group participant the caller must supply the exact roster/key generation,
// SSRC, and chosen role from the existing publication transaction. This
// adapter never treats a provider frame as permission to publish a new ghost.
type WhatsAppVideoSpec struct {
	CallID      string
	Generation  uint64
	Participant *rtcwire.ParticipantSource
	Source      sfuroom.MediaSource
	Orientation uint8
	Current     func() bool
}

func (s WhatsAppVideoSpec) valid() bool {
	if s.Current == nil || !s.Current() || s.CallID == "" || len(s.CallID) > 256 || s.Generation == 0 || s.Orientation > 3 ||
		(s.Source != sfuroom.Camera && s.Source != sfuroom.ScreenShare) {
		return false
	}
	if s.Participant == nil {
		return true
	}
	p := s.Participant
	roster, key := uint32(s.Generation>>32), uint32(s.Generation)
	return roster != 0 && key != 0 && key <= roster &&
		p.ParticipantID != "" && len(p.ParticipantID) <= 512 && p.Device != "" && len(p.Device) <= 512 &&
		p.SSRC != 0 && p.RTPClockRate == 90000 && p.SampleRate == 0 && !p.Discontinuity &&
		p.ScreenShare == (s.Source == sfuroom.ScreenShare) && (!p.ScreenShare || p.RoleRevision != 0)
}

type GoWhatsAppVideo struct {
	spec      WhatsAppVideoSpec
	pub       videoPublisher
	codec     *video.Process
	ctx       context.Context
	cancel    context.CancelFunc
	clock     video.Clock
	headers   video.H264ParameterSets
	pushMu    sync.Mutex
	permitMu  sync.Mutex
	permits   map[uint64]func() bool
	started   bool
	running   atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

// NewGoWhatsAppVideo opens an encrypted H.264 publication on a prepared room.
// requestIDR must be nonblocking; the call actor owns rate limiting, exact
// provider feedback, and restarting the codec generation on the next IDR.
func NewGoWhatsAppVideo(ctx context.Context, binary string, spec WhatsAppVideoSpec, room *sfuroom.Room, scope *mediakey.Scope, requestIDR func()) (*GoWhatsAppVideo, error) {
	if ctx == nil || ctx.Err() != nil || !spec.valid() || room == nil || requestIDR == nil {
		return nil, ErrVideoGeneration
	}
	life, cancel := context.WithCancel(ctx)
	current := func() bool { return life.Err() == nil && spec.Current() }
	pub, err := room.PublishEncrypted(scope, sfuroom.PublishOptions{
		Source: spec.Source, Width: 640, Height: 480, Current: current, RequestKeyFrame: requestIDR,
	})
	if err != nil {
		cancel()
		return nil, err
	}
	return newGoWhatsAppVideo(life, cancel, binary, spec, pub)
}

func newGoWhatsAppVideo(ctx context.Context, cancel context.CancelFunc, binary string, spec WhatsAppVideoSpec, pub videoPublisher) (*GoWhatsAppVideo, error) {
	if !spec.valid() || ctx.Err() != nil || pub == nil {
		cancel()
		if pub != nil {
			_ = pub.Close()
		}
		return nil, ErrVideoGeneration
	}
	if spec.Participant != nil {
		value := *spec.Participant
		spec.Participant = &value
	}
	v := &GoWhatsAppVideo{spec: spec, pub: pub, ctx: ctx, cancel: cancel, permits: make(map[uint64]func() bool)}
	p, err := video.Start(ctx, binary, video.Config{Codec: video.H264, Target: video.ToMatrix, Orientation: spec.Orientation}, v.live)
	if err != nil {
		cancel()
		return nil, errors.Join(err, pub.Close())
	}
	v.codec = p
	return v, nil
}

func (v *GoWhatsAppVideo) live() bool { return v != nil && v.ctx.Err() == nil && v.spec.Current() }

// Push runs on the bounded video lane, not the gateway's control/audio lane.
// Changes in provider SSRC, role or camera generation cannot enter this
// decoder. A matching discontinuity retires the old prediction chain.
func (v *GoWhatsAppVideo) Push(m rtcwire.Message) error {
	return v.PushIfCurrent(m, func() bool { return true })
}

// PushIfCurrent carries the exact IPC role/queue guard through the native
// codec. The decoder must not lend a newer role's approval to an old frame.
func (v *GoWhatsAppVideo) PushIfCurrent(m rtcwire.Message, current func() bool) error {
	if current == nil || !current() || !v.live() || m.CallID != v.spec.CallID || m.Generation != v.spec.Generation {
		return ErrVideoGeneration
	}
	gap := false
	if v.spec.Participant != nil {
		if m.Type != "whatsapp_participant_video" || rtcwire.ValidateParticipantFrame(m) != nil {
			return ErrVideoGeneration
		}
		src := *m.ParticipantSource
		gap = src.Discontinuity
		src.Discontinuity = false
		if src != *v.spec.Participant {
			return ErrVideoGeneration
		}
	} else if m.Type != "whatsapp_video" || m.ParticipantSource != nil {
		return ErrVideoGeneration
	}
	if !v.live() {
		return ErrVideoGeneration
	}
	if gap || m.Orientation != int(v.spec.Orientation) {
		v.cancel()
		return video.ErrDiscontinuity
	}
	v.pushMu.Lock()
	defer v.pushMu.Unlock()
	if !v.live() {
		return ErrVideoGeneration
	}
	update, err := v.headers.Prepare(m.Data)
	if err != nil || (update.Changed && v.started) {
		v.cancel()
		v.headers.Reset()
		return video.ErrDiscontinuity
	}
	if !update.Picture {
		return nil
	}
	if !v.pub.Ready() {
		return sfuroom.ErrTrackNotReady
	}
	if !v.started && !update.Independent {
		return ErrAwaitVideoKeyFrame
	}
	ticks, _, err := v.clock.Advance(uint32(m.Timestamp))
	if err != nil {
		v.cancel()
		return video.ErrDiscontinuity
	}
	v.permitMu.Lock()
	if len(v.permits) >= 12 || !v.live() || !current() {
		v.permitMu.Unlock()
		v.cancel()
		return video.ErrDiscontinuity
	}
	v.permits[ticks] = current
	v.permitMu.Unlock()
	if err = v.codec.Push(video.Frame{Data: update.Data, Ticks: ticks}); err != nil {
		v.permitMu.Lock()
		delete(v.permits, ticks)
		v.permitMu.Unlock()
		v.cancel()
		return err
	}
	v.started = true
	return nil
}

func (v *GoWhatsAppVideo) Run(ctx context.Context) error {
	if ctx == nil || !v.live() || !v.running.CompareAndSwap(false, true) {
		return ErrVideoGeneration
	}
	defer v.cancel()
	for v.live() {
		pkt, err := v.codec.Read(ctx)
		if err != nil {
			return err
		}
		v.permitMu.Lock()
		guard, ok := v.permits[pkt.Ticks]
		delete(v.permits, pkt.Ticks)
		v.permitMu.Unlock()
		if !ok || !guard() {
			return video.ErrDiscontinuity
		}
		if err = v.pub.WriteTimedVideo(pkt.Encoded, pkt.Ticks, func() bool {
			return ctx.Err() == nil && v.live() && guard() && pkt.Fresh(time.Now())
		}); err != nil {
			return err
		}
	}
	return ErrVideoGeneration
}

func (v *GoWhatsAppVideo) Close() error {
	if v == nil {
		return nil
	}
	v.closeOnce.Do(func() {
		v.cancel()
		v.codec.Close()
		v.pushMu.Lock()
		v.headers.Reset()
		v.permitMu.Lock()
		clear(v.permits)
		v.permitMu.Unlock()
		v.pushMu.Unlock()
		v.closeErr = v.pub.Close()
	})
	return v.closeErr
}

type presentationClock struct {
	seen bool
	last uint64
}

func (c *presentationClock) advance(now uint64) (time.Duration, error) {
	if !c.seen {
		c.last, c.seen = now, true
		return time.Second / 30, nil
	}
	if now <= c.last || now-c.last > 90000 {
		return 0, video.ErrDiscontinuity
	}
	d := time.Duration(now-c.last) * time.Second / 90000
	c.last = now
	return d, nil
}

// MatrixVideoSpec is selected by the answer/control actor from the exact
// accepted Matrix participant. Generation is required for negotiated group
// camera/screen replacement. Legacy direct routes continue using zero.
type MatrixVideoSpec struct {
	CallID     string
	Group      bool
	Generation uint64
	Source     sfuroom.MediaSource
	Peer       mediakey.Binding
	RateTier   uint8
	Current    func() bool
	onStart    func() // called once after the generation-start control actually crossed IPC
}

func (s MatrixVideoSpec) valid() bool {
	return s.CallID != "" && len(s.CallID) <= 256 && s.Current != nil && s.Current() &&
		s.Peer.User != "" && s.Peer.Member != "" && s.Peer.JoinEpoch != 0 && s.RateTier <= 2 &&
		(s.Source == sfuroom.Camera || s.Source == sfuroom.ScreenShare && s.Group && s.Generation != 0)
}

type GoMatrixVideo struct {
	spec    MatrixVideoSpec
	sub     videoSubscriber
	binary  string
	ctx     context.Context
	cancel  context.CancelFunc
	running atomic.Bool
}

// NewGoMatrixVideo only accepts a subscription scoped to a confirmed
// participant's selected camera or screen. The controlling actor owns
// source replacements, camera/mute/stop controls, and still-current retries.
func NewGoMatrixVideo(ctx context.Context, binary string, spec MatrixVideoSpec, sub *sfuroom.Subscription) (*GoMatrixVideo, error) {
	if sub == nil {
		return nil, ErrVideoGeneration
	}
	return newGoMatrixVideo(ctx, binary, spec, sub)
}

func newGoMatrixVideo(ctx context.Context, binary string, spec MatrixVideoSpec, sub videoSubscriber) (*GoMatrixVideo, error) {
	if ctx == nil || ctx.Err() != nil || !spec.valid() || sub == nil || !sub.Live() {
		return nil, ErrVideoGeneration
	}
	life, cancel := context.WithCancel(ctx)
	return &GoMatrixVideo{spec: spec, sub: sub, binary: binary, ctx: life, cancel: cancel}, nil
}

func (v *GoMatrixVideo) live() bool {
	return v != nil && v.ctx.Err() == nil && v.spec.Current() && v.sub.Live()
}

func (v *GoMatrixVideo) Close() {
	if v != nil {
		v.cancel()
	}
}

// RequestFreshEncoder is called on the admitted WhatsApp keyframe request.
// The actor then replaces this one-shot route with a new encoder, making
// the first output an IDR. Old pending IPC writes fail their final guard.
func (v *GoMatrixVideo) RequestFreshEncoder() { v.Close() }

func nativeCodec(codec mediakey.Codec) video.Codec {
	switch codec {
	case mediakey.H264:
		return video.H264
	case mediakey.VP8:
		return video.VP8
	case mediakey.VP9:
		return video.VP9
	default:
		return 0
	}
}

type matrixPicture struct {
	orientation uint8
	visibleAt   time.Time
}

func (v *GoMatrixVideo) Run(dst *rtcwire.Peer) (result error) {
	if dst == nil || !v.live() || !v.running.CompareAndSwap(false, true) {
		return ErrVideoGeneration
	}
	defer v.cancel()
	var p *video.Process
	var codec video.Codec
	var clock video.Clock
	var lastRequest time.Time
	var pump <-chan error
	meta := &matrixVideoMetadata{frames: make(map[uint64]matrixPicture)}
	defer func() {
		if p != nil {
			v.cancel()
			p.Close()
			if err := <-pump; err != nil && !errors.Is(err, video.ErrScope) && !errors.Is(err, context.Canceled) {
				result = errors.Join(result, err)
			}
		}
	}()
	for v.live() {
		select {
		case err := <-pump:
			pump = nil
			p.Close()
			p = nil
			return err
		default:
		}
		frame, err := v.sub.ReadFrame(v.ctx)
		if errors.Is(err, sfuroom.ErrRemoteReadWindow) {
			continue
		}
		if err != nil {
			return err
		}
		if !v.live() || frame.Peer != v.spec.Peer || frame.Source != v.spec.Source || frame.Orientation > 3 {
			return ErrVideoGeneration
		}
		currentCodec := nativeCodec(frame.Codec)
		if currentCodec == 0 {
			return video.ErrFormat
		}
		if p != nil && (frame.Discontinuity || codec != currentCodec) {
			return video.ErrDiscontinuity
		}
		if p == nil {
			if !video.CanStart(currentCodec, frame.Data) {
				now := time.Now()
				if lastRequest.IsZero() || now.Sub(lastRequest) >= 2*time.Second {
					// A subscription may otherwise wait an entire source GOP.
					if err = v.sub.RequestKeyFrame(); err != nil {
						return err
					}
					lastRequest = now
				}
				continue
			}
			codec = currentCodec
			p, err = video.Start(v.ctx, v.binary, video.Config{Codec: codec, Target: video.ToWhatsApp, RateTier: v.spec.RateTier}, v.live)
			if err != nil {
				return err
			}
			done := make(chan error, 1)
			pump = done
			go func(proc *video.Process) {
				err := v.sendMatrixVideo(dst, proc, meta)
				done <- err
				v.cancel()
			}(p)
		}
		ticks, _, err := clock.Advance(frame.RTPTimestamp)
		if err != nil {
			return err
		}
		if !meta.add(ticks, matrixPicture{frame.Orientation, time.Now()}) {
			return video.ErrDiscontinuity
		}
		if err = p.Push(video.Frame{Ticks: ticks, Data: frame.Data}); err != nil {
			return err
		}
	}
	return ErrVideoGeneration
}

type matrixVideoMetadata struct {
	mu     sync.Mutex
	frames map[uint64]matrixPicture
}

func (m *matrixVideoMetadata) add(pts uint64, v matrixPicture) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Hidden reference pictures legitimately have no video output. Retire
	// their presentation metadata without retaining it across a quiet gap.
	for key, p := range m.frames {
		if v.visibleAt.Sub(p.visibleAt) >= 250*time.Millisecond {
			delete(m.frames, key)
		}
	}
	if len(m.frames) >= 16 {
		return false
	}
	m.frames[pts] = v
	return true
}

func (m *matrixVideoMetadata) take(pts uint64) (matrixPicture, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.frames[pts]
	for key := range m.frames {
		if key <= pts {
			delete(m.frames, key)
		}
	}
	return p, ok
}

func (v *GoMatrixVideo) sendMatrixVideo(dst *rtcwire.Peer, proc *video.Process, meta *matrixVideoMetadata) error {
	var clock presentationClock
	started := false
	for v.live() {
		p, err := proc.Read(v.ctx)
		if err != nil {
			return err
		}
		picture, ok := meta.take(p.Ticks)
		age := time.Since(picture.visibleAt)
		if !ok || age < 0 || age >= 250*time.Millisecond || len(p.Encoded) > rtcwire.MaxQueuedVideoBytes {
			return video.ErrDiscontinuity
		}
		delta, err := clock.advance(p.Ticks)
		if err != nil {
			return err
		}
		guard := func() bool {
			return v.live() && p.Fresh(time.Now()) && time.Since(picture.visibleAt) < 250*time.Millisecond
		}
		deadline := picture.visibleAt.Add(250 * time.Millisecond)
		send := func(m rtcwire.Message) error {
			ctx, cancel := context.WithDeadline(v.ctx, deadline)
			defer cancel()
			ok, e := dst.SendContextIfCurrent(ctx, m, guard)
			if e != nil {
				return e
			}
			if !ok {
				return ErrVideoGeneration
			}
			return nil
		}
		if !started {
			kind := "matrix_video_start"
			if v.spec.Source == sfuroom.ScreenShare {
				kind = "matrix_video_screen_start"
			}
			if !p.KeyFrame {
				return video.ErrDiscontinuity
			}
			if err = send(rtcwire.Message{Type: kind, CallID: v.spec.CallID, Group: v.spec.Group, Generation: v.spec.Generation}); err != nil {
				return err
			}
			started = true
			if v.spec.onStart != nil {
				v.spec.onStart()
			}
		}
		if err = send(rtcwire.Message{Type: "matrix_video", CallID: v.spec.CallID, Generation: v.spec.Generation,
			Orientation: int(picture.orientation), DurationUS: delta.Microseconds(), Data: p.Encoded}); err != nil {
			return err
		}
	}
	return ErrVideoGeneration
}
