package connector

import (
	"context"
	"sync"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

// The audio lane is independent of the video lane's provider-side upgrade.
// Each retains FIFO ordering; RTC wire still serializes complete IPC frames.
func startRTCMediaCallbackLane(ctx context.Context, stop context.CancelFunc, wireCallID string,
	process func(update rtcMediaCallback) error,
) func(rtcMediaCallback) {
	queue := make(chan rtcMediaCallback, 32)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case update := <-queue:
				if ctx.Err() != nil {
					return
				}
				if err := process(update); err != nil {
					stop()
					return
				}
			}
		}
	}()
	return func(update rtcMediaCallback) {
		update.msg.CallID = wireCallID
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
		case queue <- update:
		default:
			stop()
		}
	}
}

type rtcMediaCallback struct {
	msg          rtcwire.Message
	upgrade      uint64
	cameraResume uint64
}

func routeRTCMediaCallbacks(ctx context.Context, stop context.CancelFunc, wireCallID string,
	video, audio func(rtcMediaCallback) error,
) func(rtcMediaCallback) {
	videoLane := startRTCMediaCallbackLane(ctx, stop, wireCallID, video)
	audioLane := startRTCMediaCallbackLane(ctx, stop, wireCallID, audio)
	return func(update rtcMediaCallback) {
		if update.msg.Type == "whatsapp_audio_mute" || update.msg.Type == "whatsapp_audio_unmute" {
			audioLane(update)
			return
		}
		videoLane(update)
	}
}

// directCameraCutover closes local frame admission synchronously when provider
// state arrives. Only the matching successful IPC start may reopen it. It can
// record controls during ringing, before the incoming media bus exists.
type directCameraCutover struct {
	mu                     sync.Mutex
	bus                    *voipbridge.MediaBus
	revision               uint64
	stopped, awaitingStart bool
}

func (g *directCameraCutover) attach(bus *voipbridge.MediaBus) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bus = bus
	g.applyLocked()
}

func (g *directCameraCutover) stage(state int) uint64 {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case state == 6 && !g.stopped:
		g.revision++
		g.stopped, g.awaitingStart = true, false
		g.applyLocked()
	case state == 1 && g.stopped:
		g.revision++
		g.stopped, g.awaitingStart = false, true
		g.applyLocked()
		return g.revision
	}
	return 0
}

func (g *directCameraCutover) startWritten(revision uint64) {
	if g == nil || revision == 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.stopped && g.awaitingStart && revision == g.revision {
		g.awaitingStart = false
		g.applyLocked()
	}
}

func (g *directCameraCutover) applyLocked() {
	if g.bus != nil {
		g.bus.SetDirectVideoFence(g.revision, !g.stopped && !g.awaitingStart)
	}
}
