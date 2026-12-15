package connector

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

// Pickup hands the admitted batch to the worker without waiting for provider
// I/O. One lane must be able to accept the full batch, even under backpressure.
const rtcAudioControlQueueDepth = rtcwire.MaxPickupControls
const rtcAudioControlBudget = 10 * time.Second

var errRTCAudioControlQueueFull = errors.New("RTC audio control queue full")

type rtcAudioControlUpdate struct {
	muted      bool
	generation uint64
	deadline   time.Time
}

// Matrix audio controls must not make the gateway's sole IPC reader wait on
// WhatsApp signalling. The local PCM gate closes synchronously. Only a
// successful, still-current and live unmute can reopen it.
type rtcProviderAudioControl struct {
	ctx   context.Context
	mute  func(bool)
	queue chan rtcAudioControlUpdate

	mu         sync.Mutex
	generation uint64
}

func startRTCProviderAudioControl(ctx context.Context, mute func(bool),
	signal func(context.Context, bool) error, failed func(error),
) *rtcProviderAudioControl {
	control := &rtcProviderAudioControl{
		ctx: ctx, mute: mute, queue: make(chan rtcAudioControlUpdate, rtcAudioControlQueueDepth),
	}
	go control.run(signal, failed)
	return control
}

func (c *rtcProviderAudioControl) enqueue(muted bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ctx.Err(); err != nil {
		return err
	}
	c.generation++
	if muted {
		c.mute(true)
	}
	update := rtcAudioControlUpdate{muted, c.generation, time.Now().Add(rtcAudioControlBudget)}
	select {
	case c.queue <- update:
		return nil
	default:
		c.mute(true)
		return errRTCAudioControlQueueFull
	}
}

func (c *rtcProviderAudioControl) run(signal func(context.Context, bool) error, failed func(error)) {
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.mute(true)
	}()
	for {
		select {
		case <-c.ctx.Done():
			return
		case update := <-c.queue:
			if c.ctx.Err() != nil {
				return
			}
			attempt, cancel := context.WithDeadline(c.ctx, update.deadline)
			err := attempt.Err()
			if err == nil {
				err = signal(attempt, update.muted)
				if err == nil {
					err = attempt.Err()
				}
			}
			cancel()

			c.mu.Lock()
			if err != nil {
				c.mute(true)
			} else if !update.muted && update.generation == c.generation && c.ctx.Err() == nil {
				c.mute(false)
			}
			c.mu.Unlock()
			if err != nil {
				if c.ctx.Err() == nil {
					failed(err)
				}
				return
			}
		}
	}
}
