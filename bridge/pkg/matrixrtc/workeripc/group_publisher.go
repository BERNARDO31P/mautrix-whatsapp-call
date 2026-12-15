package workeripc

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/video"
)

const (
	groupAudioHold        = time.Second
	groupVideoHold        = 2 * time.Second
	groupKeyframeInterval = 250 * time.Millisecond
)

type groupMic interface {
	Push(context.Context, rtcwire.Message, func() bool) error
	Close() error
}
type groupCamera interface {
	PushIfCurrent(rtcwire.Message, func() bool) error
	Run(context.Context) error
	Close() error
}

type ghostAudioSpec struct {
	CallID      string
	Generation  uint64
	Binding     rtcwire.ParticipantBinding
	SSRC, Clock uint32
	Current     func() bool
}
type ghostVideoSpec struct {
	CallID      string
	Generation  uint64
	Source      rtcwire.ParticipantSource
	Orientation uint8
	Current     func() bool
	Refresh     func()
}

type ghostPublisherFactories struct {
	audio   func(ghostAudioSpec) (groupMic, error)
	video   func(ghostVideoSpec) (groupCamera, error)
	mute    func(func() bool) (io.Closer, error)
	request func(context.Context, rtcwire.Message, func() bool) error
}
type ghostPublisherConfig struct {
	CallID, Ghost string
	Generation    uint64
	Sources       []rtcwire.ParticipantBinding
	Current       func() bool
}

type ghostState struct {
	binding                            rtcwire.ParticipantBinding
	micKnown, muted, cameraOff, screen bool
	role                               uint64
	headerSSRC                         uint32
	headers                            video.H264ParameterSets
}
type audioSelection struct {
	source            *ghostState
	ssrc, clock, last uint32
	seen              bool
	at                time.Time
	live              atomic.Bool
	out               groupMic
}
type videoSelection struct {
	source        *ghostState
	ssrc, last    uint32
	role          uint64
	rotation      uint8
	at            time.Time
	seen          bool
	live, refresh atomic.Bool
	out           groupCamera
	done          chan struct{}
	err           error // set before done is closed
}
type ghostFeedback struct {
	source  rtcwire.ParticipantSource
	current func() bool
}

type ghostPublisher struct {
	now func() time.Time // monotonic source-selection clock

	cfg          ghostPublisherConfig
	factory      ghostPublisherFactories
	ctx          context.Context
	cancel       context.CancelFunc
	mu           sync.Mutex
	source       map[groupSourceID]*ghostState
	microphone   *audioSelection
	mutedTrack   io.Closer
	mutedLife    *atomic.Bool
	camera       *videoSelection
	feedback     chan ghostFeedback
	feedbackDone chan struct{}
	closed       atomic.Bool
	feedbackErr  atomic.Pointer[error]
	closeOnce    sync.Once
	closeErr     error
}

func newGhostPublisher(ctx context.Context, cfg ghostPublisherConfig, f ghostPublisherFactories) (*ghostPublisher, error) {
	roster, key := uint32(cfg.Generation>>32), uint32(cfg.Generation)
	if ctx == nil || ctx.Err() != nil || cfg.Current == nil || !cfg.Current() || cfg.CallID == "" ||
		cfg.Ghost == "" || roster == 0 || key == 0 || key > roster || len(cfg.Sources) == 0 || len(cfg.Sources) > 32 ||
		f.audio == nil || f.video == nil || f.mute == nil || f.request == nil {
		return nil, ErrGroupPublication
	}
	life, cancel := context.WithCancel(ctx)
	g := &ghostPublisher{now: time.Now, cfg: cfg, factory: f, ctx: life, cancel: cancel, source: make(map[groupSourceID]*ghostState), feedback: make(chan ghostFeedback, 8), feedbackDone: make(chan struct{})}
	for _, b := range cfg.Sources {
		src := groupSourceID{b.ParticipantID, b.Device}
		if b.ParticipantID == "" || b.Device == "" || b.GhostMXID != cfg.Ghost || g.source[src] != nil {
			cancel()
			return nil, ErrGroupPublication
		}
		g.source[src] = &ghostState{binding: b}
	}
	go g.feedbackLoop()
	return g, nil
}
func (g *ghostPublisher) GhostIdentity() string { return g.cfg.Ghost }
func (g *ghostPublisher) live() bool {
	return g != nil && !g.closed.Load() && g.ctx.Err() == nil && g.cfg.Current()
}

func (g *ghostPublisher) feedbackLoop() {
	defer close(g.feedbackDone)
	last := make(map[groupSourceID]time.Time)
	for g.live() {
		select {
		case <-g.ctx.Done():
			return
		case event := <-g.feedback:
			active := func() bool { return g.live() && event.current != nil && event.current() }
			if !active() {
				continue
			}
			s := event.source
			k := groupSourceID{s.ParticipantID, s.Device}
			now := time.Now()
			if g.source[k] == nil || now.Sub(last[k]) < groupKeyframeInterval {
				continue
			}
			// Request grammar identifies the exact provider SSRC; role and
			// revision stay enforced by active, not implicit wire fields.
			s.Discontinuity, s.ScreenShare, s.RoleRevision, s.SampleRate = false, false, 0, 0
			m := rtcwire.Message{Type: "matrix_participant_keyframe", CallID: g.cfg.CallID, Group: true, Generation: g.cfg.Generation, ParticipantSource: &s}
			if !rtcwire.ValidParticipantKeyframe(m) {
				continue
			}
			ctx, cancel := context.WithTimeout(g.ctx, time.Second)
			e := g.factory.request(ctx, m, active)
			cancel()
			if e != nil && active() {
				g.feedbackErr.Store(&e)
				g.cancel()
				return
			}
			if e == nil && active() {
				last[k] = now
			}
		}
	}
}

func (g *ghostPublisher) request(src rtcwire.ParticipantSource, current func() bool) {
	if !g.live() {
		return
	}
	select {
	case g.feedback <- ghostFeedback{src, current}:
	default: // frame arrivals can retry; never grow an unbounded request queue
	}
}

func (g *ghostPublisher) stopMic() error {
	if g.microphone == nil {
		return nil
	}
	m := g.microphone
	g.microphone = nil
	m.live.Store(false)
	return m.out.Close()
}
func (g *ghostPublisher) stopMute() error {
	if g.mutedTrack == nil {
		return nil
	}
	g.mutedLife.Store(false)
	e := g.mutedTrack.Close()
	g.mutedTrack, g.mutedLife = nil, nil
	return e
}
func (g *ghostPublisher) stopCamera() error {
	if g.camera == nil {
		return nil
	}
	v := g.camera
	g.camera = nil
	v.live.Store(false)
	e := v.out.Close()
	<-v.done
	return e
}
func (g *ghostPublisher) Close() error {
	g.closeOnce.Do(func() {
		g.closed.Store(true)
		g.cancel()
		g.mu.Lock()
		defer g.mu.Unlock()
		g.closeErr = errors.Join(g.stopCamera(), g.stopMic(), g.stopMute())
		for _, v := range g.source {
			v.headers.Reset()
		}
		<-g.feedbackDone
		if e := g.feedbackErr.Load(); e != nil {
			g.closeErr = errors.Join(g.closeErr, *e)
		}
	})
	return g.closeErr
}

func (g *ghostPublisher) HandleGroupFrame(ctx context.Context, m rtcwire.Message, guard func() bool) error {
	if !g.live() || ctx == nil || ctx.Err() != nil || guard == nil || !guard() ||
		m.CallID != g.cfg.CallID || m.Generation != g.cfg.Generation {
		return ErrGroupPublication
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.live() || !guard() {
		return ErrGroupPublication
	}
	if m.Type == "whatsapp_participant_state" {
		if !rtcwire.ValidParticipantState(m) {
			return ErrGroupPublication
		}
		b := m.ParticipantBindings[0]
		p := g.source[groupSourceID{b.ParticipantID, b.Device}]
		if p == nil || p.binding != b {
			return ErrGroupPublication
		}
		return g.state(p, m.State, m.Timestamp)
	}
	if rtcwire.ValidateParticipantFrame(m) != nil {
		return ErrGroupPublication
	}
	src := *m.ParticipantSource
	p := g.source[groupSourceID{src.ParticipantID, src.Device}]
	if p == nil {
		return ErrGroupPublication
	}
	if m.Type == "whatsapp_participant_audio" {
		return g.audio(ctx, p, src, m, guard)
	}
	return g.picture(p, src, m, guard)
}

func (g *ghostPublisher) state(p *ghostState, state int, revision uint64) error {
	switch state {
	case 1, 2:
		p.micKnown, p.muted = true, state == 1
		if p.muted && g.microphone != nil && g.microphone.source == p {
			if e := g.stopMic(); e != nil {
				return e
			}
		}
		all := true
		for _, s := range g.source {
			all = all && s.micKnown && s.muted
		}
		if !all {
			return g.stopMute()
		}
		if g.mutedTrack == nil {
			l := &atomic.Bool{}
			l.Store(true)
			m, e := g.factory.mute(func() bool { return l.Load() && g.live() })
			if e != nil {
				l.Store(false)
				return e
			}
			if m == nil {
				l.Store(false)
				return ErrGroupPublication
			}
			g.mutedLife, g.mutedTrack = l, m
		}
	case 3, 4:
		p.cameraOff = state == 3
		if p.cameraOff && !p.screen {
			p.headers.Reset()
			if g.camera != nil && g.camera.source == p {
				return g.stopCamera()
			}
		}
	case 5, 6:
		screen := state == 5
		if revision < p.role {
			return nil
		}
		if revision == p.role && screen != p.screen {
			return ErrGroupPublication
		}
		changed := p.role != revision || p.screen != screen
		p.role, p.screen = revision, screen
		if changed {
			p.headers.Reset()
			if g.camera != nil && g.camera.source == p {
				return g.stopCamera()
			}
		}
	default:
		return ErrGroupPublication
	}
	return nil
}

func freshRTP(last, ts uint32) bool {
	d := ts - last
	return d != 0 && d < 1<<31
}
func (g *ghostPublisher) audio(ctx context.Context, p *ghostState, s rtcwire.ParticipantSource, m rtcwire.Message, guard func() bool) error {
	if p.muted {
		return nil
	}
	now, ts := g.now(), uint32(m.Timestamp)
	v := g.microphone
	if v != nil && (v.source != p || v.ssrc != s.SSRC || v.clock != s.RTPClockRate) {
		if now.Sub(v.at) < groupAudioHold {
			return nil
		}
		if e := g.stopMic(); e != nil {
			return e
		}
		v = nil
	}
	if v != nil && v.seen && !freshRTP(v.last, ts) {
		return nil
	}
	if v == nil {
		if e := g.stopMute(); e != nil {
			return e
		}
		v = &audioSelection{source: p, ssrc: s.SSRC, clock: s.RTPClockRate, at: now}
		v.live.Store(true)
		out, e := g.factory.audio(ghostAudioSpec{g.cfg.CallID, g.cfg.Generation, p.binding, s.SSRC, s.RTPClockRate,
			func() bool { return g.live() && v.live.Load() }})
		if e != nil || out == nil {
			v.live.Store(false)
			return errors.Join(ErrGroupPublication, e)
		}
		v.out, g.microphone = out, v
	}
	if e := v.out.Push(ctx, m, guard); e != nil {
		if errors.Is(e, errGroupTrackNotReady) {
			return nil
		}
		if !guard() {
			return nil
		}
		return e
	}
	v.last, v.seen, v.at = ts, true, now
	return nil
}

var errGroupTrackNotReady = errors.New("group member track is not ready")

var ErrAwaitVideoKeyFrame = errors.New("MatrixRTC video awaits an independent keyframe")

func (g *ghostPublisher) picture(p *ghostState, s rtcwire.ParticipantSource, m rtcwire.Message, guard func() bool) error {
	if p.role == 0 || p.role != s.RoleRevision || p.screen != s.ScreenShare || p.cameraOff && !p.screen {
		return nil
	}
	now, ts := g.now(), uint32(m.Timestamp)
	v := g.camera
	if v != nil && (v.source != p || v.ssrc != s.SSRC) {
		if now.Sub(v.at) < groupVideoHold {
			return nil
		}
		if e := g.stopCamera(); e != nil {
			return e
		}
		v = nil
	}
	if v != nil && v.seen && !freshRTP(v.last, ts) {
		return nil
	}
	if p.headerSSRC != s.SSRC || s.Discontinuity {
		p.headers.Reset()
		p.headerSSRC = s.SSRC
	}
	unit, e := p.headers.Prepare(m.Data)
	if e != nil {
		if v != nil {
			if e = g.stopCamera(); e != nil {
				return e
			}
		}
		g.request(s, guard)
		return nil
	}
	stopped := false
	if v != nil {
		select {
		case <-v.done:
			stopped = true
			if v.err != nil && !errors.Is(v.err, video.ErrDiscontinuity) && !errors.Is(v.err, video.ErrPipeline) &&
				!errors.Is(v.err, video.ErrScope) && !errors.Is(v.err, context.Canceled) && !v.refresh.Load() {
				return v.err
			}
		default:
		}
	}
	replace := v != nil && (stopped || v.refresh.Load() || v.role != p.role || v.rotation != uint8(m.Orientation) || unit.Changed || s.Discontinuity)
	if replace {
		if e = g.stopCamera(); e != nil {
			return e
		}
		v = nil
	}
	if !unit.Picture {
		return nil
	}
	if v == nil && !unit.Independent {
		g.request(s, guard)
		return nil
	}
	if v == nil {
		v = &videoSelection{source: p, ssrc: s.SSRC, role: p.role, rotation: uint8(m.Orientation), at: now, done: make(chan struct{})}
		v.live.Store(true)
		current := func() bool { return g.live() && v.live.Load() && !v.refresh.Load() }
		// The RTCP callback only signals; no SDK or gateway writes occur
		// on the RTP/RTCP callback stack. The next input starts a new GOP.
		out, e := g.factory.video(ghostVideoSpec{g.cfg.CallID, g.cfg.Generation, s, uint8(m.Orientation), current, func() {
			if g.live() && v.live.Load() && v.refresh.CompareAndSwap(false, true) {
				g.request(s, func() bool { return g.live() && v.live.Load() })
			}
		}})
		if e != nil || out == nil {
			v.live.Store(false)
			return errors.Join(ErrGroupPublication, e)
		}
		v.out, g.camera = out, v
		go func() {
			v.err = out.Run(g.ctx)
			close(v.done)
		}()
	}
	m.Data = unit.Data
	clean := s
	clean.Discontinuity = false // the replacement decoder is already a new GOP
	m.ParticipantSource = &clean
	if e = v.out.PushIfCurrent(m, guard); e != nil {
		if errors.Is(e, errGroupTrackNotReady) || errors.Is(e, ErrAwaitVideoKeyFrame) {
			// Keep the already negotiated publication open. A supporting
			// SFU may bind shortly after its publish reply; tearing down on
			// the first predictive packet can prevent every IDR from landing.
			g.request(s, guard)
			return nil
		}
		if !guard() {
			return nil
		}
		if errors.Is(e, video.ErrDiscontinuity) || !v.live.Load() || v.refresh.Load() {
			if e = g.stopCamera(); e != nil {
				return e
			}
			g.request(s, guard)
			return nil
		}
		return e
	}
	v.seen, v.last, v.at = true, ts, now
	return nil
}

// rotateSenderOutput preserves exact provider mute/role state but retires old
// codec state, RTP/NACK stream and publication before activating a new key.
func (g *ghostPublisher) rotateSenderOutput(commit func() error) error {
	if commit == nil || !g.live() {
		return ErrGroupPublication
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.live() {
		return ErrGroupPublication
	}
	if e := errors.Join(g.stopCamera(), g.stopMic(), g.stopMute()); e != nil {
		return e
	}
	for _, source := range g.source {
		source.headers.Reset()
		source.headerSSRC = 0
	}
	if e := commit(); e != nil {
		return e
	}
	for _, source := range g.source {
		if source.micKnown && source.muted {
			// Recreates a muted publication only if all mapped provider
			// sources are currently known muted, matching original state.
			return g.state(source, 1, 0)
		}
	}
	return nil
}
