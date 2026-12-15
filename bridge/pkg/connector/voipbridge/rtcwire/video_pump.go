package rtcwire

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const videoPumpControls = MaxPickupControls
const videoPumpFrames = 4
const videoPumpMaxFrameAge = 300 * time.Millisecond
const videoPumpControlBudget = 10 * time.Second

var ErrVideoControlQueueFull = errors.New("RTC video control queue full")

type videoPumpControl struct {
	msg      Message
	deadline time.Time
}

type videoPumpFrame struct {
	msg        Message
	epoch      uint64
	enqueuedAt time.Time
}

// VideoPump keeps provider camera controls, orientation and frame delivery off
// the audio/terminal reader. One worker owns their signalling order. Controls
// have their own bounded queue; congestion discards pictures, never controls.
type VideoPump struct {
	ctx context.Context

	mu       sync.Mutex
	epoch    atomic.Uint64
	wake     chan struct{}
	controls []videoPumpControl
	frames   []videoPumpFrame
	gap      bool
	refresh  bool
	stopped  atomic.Bool
}

func StartVideoPump(ctx context.Context, control func(context.Context, Message) error,
	frame func(Message, bool, func() bool) error, refresh func() error, failed func(error),
) *VideoPump {
	p := &VideoPump{ctx: ctx, wake: make(chan struct{}, 1), controls: make([]videoPumpControl, 0, videoPumpControls), frames: make([]videoPumpFrame, 0, videoPumpFrames)}
	go p.run(control, frame, refresh, failed)
	return p
}

func (p *VideoPump) notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *VideoPump) statusLocked() error {
	if err := p.ctx.Err(); err != nil {
		return err
	}
	if p.stopped.Load() {
		return context.Canceled
	}
	return nil
}

func (p *VideoPump) Control(msg Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.statusLocked(); err != nil {
		return err
	}
	// Invalidate queued and not-yet-submitted frames immediately, even when
	// the provider's preceding control or orientation update is still busy.
	p.epoch.Add(1)
	clear(p.frames)
	p.frames = p.frames[:0]
	p.gap = true
	if len(p.controls) >= videoPumpControls {
		p.stopped.Store(true) // The caller retires the whole gateway on overflow.
		p.notify()
		return ErrVideoControlQueueFull
	}
	p.controls = append(p.controls, videoPumpControl{msg, time.Now().Add(videoPumpControlBudget)})
	p.notify()
	return nil
}

// Frame transfers ownership of the freshly decoded message and its bytes.
func (p *VideoPump) Frame(msg Message) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.statusLocked() != nil {
		return
	}
	if len(p.frames) == videoPumpFrames {
		clear(p.frames)
		p.frames = p.frames[:0]
		p.gap = true
	}
	p.frames = append(p.frames, videoPumpFrame{msg, p.epoch.Load(), time.Now()})
	p.notify()
}

// RequestRefresh after media discarded during pickup does not wait for an IPC write.
func (p *VideoPump) RequestRefresh() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.statusLocked() == nil {
		p.refresh = true
		p.notify()
	}
}

func (p *VideoPump) run(control func(context.Context, Message) error, frame func(Message, bool, func() bool) error,
	refresh func() error, failed func(error),
) {
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.stopped.Store(true)
		p.controls = nil
		p.frames = nil
	}()
	for {
		p.mu.Lock()
		if p.statusLocked() != nil {
			p.mu.Unlock()
			return
		}
		var work func() error
		switch {
		case len(p.controls) != 0:
			item := p.controls[0]
			copy(p.controls, p.controls[1:])
			p.controls[len(p.controls)-1] = videoPumpControl{}
			p.controls = p.controls[:len(p.controls)-1]
			work = func() error {
				bounded, cancel := context.WithDeadline(p.ctx, item.deadline)
				defer cancel()
				if err := bounded.Err(); err != nil {
					return err
				}
				if err := control(bounded, item.msg); err != nil {
					return err
				}
				return bounded.Err()
			}
		case p.refresh:
			p.refresh = false
			work = refresh
		case len(p.frames) != 0:
			item := p.frames[0]
			copy(p.frames, p.frames[1:])
			p.frames[len(p.frames)-1] = videoPumpFrame{}
			p.frames = p.frames[:len(p.frames)-1]
			if time.Since(item.enqueuedAt) >= videoPumpMaxFrameAge {
				p.gap = true
				p.mu.Unlock()
				continue
			}
			gap := p.gap
			p.gap = false
			work = func() error {
				return frame(item.msg, gap, func() bool {
					return p.ctx.Err() == nil && !p.stopped.Load() && item.epoch == p.epoch.Load() && time.Since(item.enqueuedAt) < videoPumpMaxFrameAge
				})
			}
		}
		p.mu.Unlock()
		if work == nil {
			select {
			case <-p.ctx.Done():
				return
			case <-p.wake:
			}
			continue
		}
		p.mu.Lock()
		live := p.statusLocked() == nil
		p.mu.Unlock()
		if !live {
			return
		}
		if err := work(); err != nil {
			if p.ctx.Err() == nil {
				failed(err)
			}
			return
		}
	}
}
