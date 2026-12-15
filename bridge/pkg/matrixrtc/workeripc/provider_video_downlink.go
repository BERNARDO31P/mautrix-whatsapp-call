//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type providerVideoRoute interface {
	PushIfCurrent(rtcwire.Message, func() bool) error
	Run(context.Context) error
	Close() error
}

type goProviderCamera struct {
	call                         string
	group                        bool
	current                      func() bool
	install                      func(context.Context, WhatsAppVideoSpec, func()) (providerVideoRoute, error)
	request                      chan struct{}
	mu                           sync.Mutex
	active                       providerVideoRoute
	done                         chan error
	generation, highest, retired uint64
	orientation                  int
	stopped, muted, closed       bool
}

func hasGoVideoLanes(req rtcwire.Message) bool {
	// Call-link joins appear to the worker as an exclusive pair, but their
	// provider leg is a group. An audio-only group cannot be promoted here.
	return req.Video || !req.Group && req.Peer != "call-link"
}

func newGoProviderCamera(req rtcwire.Message, current func() bool,
	install func(context.Context, WhatsAppVideoSpec, func()) (providerVideoRoute, error)) *goProviderCamera {
	// Media cannot upgrade an audio-only provider leg. Only a connected
	// gateway's camera-active control can open this initially stopped lane.
	return &goProviderCamera{call: req.CallID, group: req.Group, stopped: !req.Video,
		current: current, request: make(chan struct{}, 1), install: install}
}

func (v *goProviderCamera) signal() {
	select {
	case v.request <- struct{}{}:
	default:
	}
}
func (v *goProviderCamera) stopLocked() error {
	if v.active == nil {
		return nil
	}
	e := v.active.Close()
	<-v.done
	v.active, v.done = nil, nil
	return e
}
func (v *goProviderCamera) Gap(_ context.Context, guard func() bool) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if !guard() || v.closed || !v.current() {
		return ErrVideoGeneration
	}
	e := v.stopLocked()
	v.signal()
	// A missing predicted frame does not retire the provider generation;
	// the same authorized camera may recover by emitting a fresh IDR.
	return e
}
func (v *goProviderCamera) Push(ctx context.Context, m rtcwire.Message, guard func() bool) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if !guard() || v.closed || !v.current() {
		return ErrVideoGeneration
	}
	switch m.Type {
	case "whatsapp_video_state":
		switch m.State {
		case 0:
			v.muted = true
			return v.stopLocked()
		case 6:
			v.muted = false
			v.stopped = !v.group
			v.retired = v.highest
			return v.stopLocked()
		case 1:
			v.stopped, v.muted = false, false
			v.signal()
		}
		return nil
	case "whatsapp_video":
	default:
		return ErrGatewayProtocol
	}
	if v.stopped || v.muted || m.Generation <= v.retired || m.Generation < v.highest || m.Generation == 0 || m.Orientation < 0 || m.Orientation > 3 {
		return nil
	}
	v.highest = m.Generation
	if v.active != nil {
		if v.generation != m.Generation || v.orientation != m.Orientation {
			if e := v.stopLocked(); e != nil {
				return e
			}
		} else {
			select {
			case <-v.done:
				// Close still owns the actual publication after Run ends.
				e := v.active.Close()
				v.active, v.done = nil, nil
				if e != nil {
					return e
				}
				v.signal()
			default:
			}
		}
	}
	if v.active == nil {
		spec := WhatsAppVideoSpec{CallID: v.call, Generation: m.Generation, Source: sfuroom.Camera, Orientation: uint8(m.Orientation),
			Current: func() bool { return ctx.Err() == nil && v.current() && guard() }}
		video, e := v.install(ctx, spec, v.signal)
		if e != nil {
			return e
		}
		v.active, v.generation, v.orientation = video, m.Generation, m.Orientation
		done := make(chan error, 1)
		v.done = done
		go func() { done <- video.Run(ctx) }()
	}
	e := v.active.PushIfCurrent(m, guard)
	switch {
	case errors.Is(e, ErrAwaitVideoKeyFrame), errors.Is(e, sfuroom.ErrTrackNotReady):
		v.signal()
		return nil
	case e != nil:
		v.signal()
		return v.stopLocked()
	default:
		return nil
	}
}
func (v *goProviderCamera) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.closed = true
	return v.stopLocked()
}

func (v *goProviderCamera) runKeyframeRequests(ctx context.Context, dst *rtcwire.Peer, current func() bool) error {
	var last time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-v.request:
		}
		if remain := time.Second - time.Since(last); !last.IsZero() && remain > 0 {
			if !waitHumanAudio(ctx, remain) {
				return ctx.Err()
			}
		}
		work, stop := context.WithTimeout(ctx, 300*time.Millisecond)
		sent, e := dst.SendContextIfCurrent(work, rtcwire.Message{Type: "matrix_video_resync", CallID: v.call}, current)
		stop()
		if e != nil || !sent {
			return errors.Join(ErrVideoGeneration, e)
		}
		last = time.Now()
	}
}

// NewGoVideoLanes binds both concrete Go/FFmpeg directions of a video call.
// Child ghost publishing uses separate independently admitted routes.
func NewGoVideoLanes(ctx context.Context, req rtcwire.Message, room *JoinedGoRoom, media AdmittedGoMedia, humanFlow focus.Flow, initial EarlyMediaState, binary string, tier uint8, independent bool) (*GoVideoLanes, error) {
	if ctx == nil || ctx.Err() != nil || !hasGoVideoLanes(req) || room == nil || !room.Live() || media.Current == nil || !media.Current() || len(media.Peers) != 1 {
		return nil, ErrVideoGeneration
	}
	human, e := room.NewHumanVideo(req.CallID, binary, media, media.Peers[0], humanFlow, req.Group && independent, tier)
	if e != nil {
		return nil, e
	}
	human.aggregateGroup = req.Group && !independent
	human.voiceStart = !req.Video
	sfu := room.primarySFU()
	if sfu == nil {
		return nil, ErrVideoGeneration
	}
	camera := newGoProviderCamera(req, media.Current, func(ctx context.Context, spec WhatsAppVideoSpec, request func()) (providerVideoRoute, error) {
		return NewGoWhatsAppVideo(ctx, binary, spec, sfu, media.Scope, request)
	})
	// Before answer, advertise a bound encrypted camera only when early
	// WhatsApp signalling reports it active. Do not send caller images:
	// the actual H.264 stream has not been admitted yet.
	var primed *sfuroom.Publisher
	if req.Video && initial.VideoStateKnown && initial.VideoState == 1 {
		primed, e = sfu.PublishEncrypted(media.Scope, sfuroom.PublishOptions{Source: sfuroom.Camera,
			Width: 640, Height: 480, Current: media.Current})
		if e != nil {
			return nil, e
		}
	}
	unprime := func() error {
		if primed != nil {
			return primed.Close()
		}
		return nil
	}
	return &GoVideoLanes{
		groupSequence: human.sequence.Load,
		seedSequence:  human.sequence.Store,
		wireStarted:   human.wireStarted.Load,
		Ready:         func() bool { return media.Current() && room.Live() && (primed == nil || primed.Ready()) },
		AfterAnswer:   unprime,
		Provider: func(ctx context.Context, m rtcwire.Message, g func() bool) error {
			if m.Type == "whatsapp_video_keyframe" {
				if g() {
					human.KeyFrame()
				}
				return nil
			}
			return camera.Push(ctx, m, g)
		}, ProviderGap: camera.Gap, Close: func() error { return errors.Join(unprime(), camera.Close()) },
		Receiving: func(ctx context.Context, dst *rtcwire.Peer, g func() bool) error {
			ctx, stop := context.WithCancel(ctx)
			defer stop()
			requested := make(chan error, 1)
			go func() { e := camera.runKeyframeRequests(ctx, dst, g); requested <- e; stop() }()
			e := human.Forward(ctx, dst, g)
			stop()
			second := <-requested
			if errors.Is(second, context.Canceled) {
				second = nil
			}
			return errors.Join(e, second)
		},
	}, nil
}
