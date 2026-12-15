package meowcaller

import (
	"context"
	"sync"
)

// audioPlayoutTransition coordinates the single direct receive producer and the
// mixed playout worker. Only the owner of direct may modify its buffer. No
// application sink callback runs under mu, and requesting mixing never waits
// for an in-flight sink write to complete.
type audioPlayoutTransition struct {
	mu        sync.Mutex
	direct    *audioPlayoutBuffer
	inFlight  chan struct{}
	requested chan struct{}
	mixing    bool
}

func newAudioPlayoutTransition(clockScale uint32) *audioPlayoutTransition {
	p := newAudioPlayoutBuffer()
	p.clockScale = clockScale
	return &audioPlayoutTransition{direct: p, requested: make(chan struct{})}
}

func (h *audioPlayoutTransition) requestMixing() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.mixing {
		h.mixing = true
		close(h.requested)
	}
}

// pushDirect is called only by the receive loop. Once mixing is requested,
// subsequent frames are routed to the bounded participant mixer even while the
// earlier direct frames are being drained by its worker.
func (h *audioPlayoutTransition) pushDirect(timestamp uint32, pcm []float32, sink AudioSink) (mixed, started bool, err error) {
	return h.pushDirectScoped(groupAudioScope{}, nil, timestamp, pcm, sink)
}

func (h *audioPlayoutTransition) pushDirectScoped(scope groupAudioScope, current func() bool, timestamp uint32, pcm []float32, sink AudioSink) (mixed, started bool, err error) {
	h.mu.Lock()
	if h.mixing {
		h.mu.Unlock()
		return true, false, nil
	}
	p := h.direct
	done := make(chan struct{})
	h.inFlight = done
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.inFlight = nil
		close(done)
		h.mu.Unlock()
	}()
	started, err = p.PushScoped(scope, current, timestamp, pcm, sink)
	return false, started, err
}

// takeForMixing transfers the entire pending direct buffer exactly once, after
// the last direct write has returned. The worker drains it before mixed output.
// Waiting for an application write is cancellable, unlike the write itself.
func (h *audioPlayoutTransition) takeForMixing(ctx context.Context) *audioPlayoutBuffer {
	select {
	case <-ctx.Done():
		return nil
	case <-h.requested:
	}
	for {
		h.mu.Lock()
		if ctx.Err() != nil {
			h.mu.Unlock()
			return nil
		}
		if h.inFlight == nil {
			p := h.direct
			h.direct = nil
			h.mu.Unlock()
			return p
		}
		done := h.inFlight
		h.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil
		case <-done:
		}
	}
}

// takeForFlush is called only after the receive producer exits and its context
// is cancelled. If the mixed worker already took the buffer, it owns the drain.
func (h *audioPlayoutTransition) takeForFlush() *audioPlayoutBuffer {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.direct
	h.direct = nil
	return p
}

// Drain the transferred buffer in order, but stop issuing writes once the
// media context is cancelled. An already running callback cannot be stopped.
func drainAudioPlayoutForMixing(ctx context.Context, p *audioPlayoutBuffer, sink AudioSink) error {
	if sink == nil {
		return p.Drain(nil)
	}
	return p.Drain(mixingDrainSink{AudioSink: sink, ctx: ctx})
}

type mixingDrainSink struct {
	AudioSink
	ctx context.Context
}

func (s mixingDrainSink) WriteFrame(frame []float32) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if err := s.AudioSink.WriteFrame(frame); err != nil {
		return err
	}
	return s.ctx.Err()
}

// A transferred group buffer must keep its original fence even when its
// owner changes to the mixed worker. Do not retain the drain context alone.
func (s mixingDrainSink) WriteGroupPCM(frame []float32, current func() bool) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if guarded, ok := s.AudioSink.(GroupPlayoutSink); ok {
		if err := guarded.WriteGroupPCM(frame, func() bool { return s.ctx.Err() == nil && current() }); err != nil {
			return err
		}
		return s.ctx.Err()
	}
	if current() {
		return s.WriteFrame(frame)
	}
	return s.ctx.Err()
}
