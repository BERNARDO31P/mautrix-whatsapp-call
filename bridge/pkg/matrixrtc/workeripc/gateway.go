package workeripc

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

const gatewayQueueCapacity = 8
const gatewayConnectedQueueBudget = 2 * time.Second

var (
	ErrGatewayEnded          = errors.New("call gateway ended")
	ErrGatewayProtocol       = errors.New("unexpected gateway frame for this call")
	ErrGatewayBacklog        = errors.New("call gateway reader backlogged")
	ErrGatewayMediaSuspended = errors.New("call gateway media generation is suspended")
)

type ingressPhase uint32

const (
	ingressBeforeDial ingressPhase = iota
	ingressRinging
	ingressJoining
	ingressConnected
)

type gatewayQueue struct {
	frames  chan rtcwire.Message
	retired chan struct{}
}

func newGatewayQueue() *gatewayQueue {
	return &gatewayQueue{make(chan rtcwire.Message, gatewayQueueCapacity), make(chan struct{})}
}

// gatewaySuspension identifies the exact gap on this ingress, not a new
// authorization. No old frame channel can become current again.
type gatewaySuspension struct {
	retired *gatewayQueue
}

type GatewayIngress struct {
	ctx           context.Context
	cancel        context.CancelFunc
	callID        string
	phase         atomic.Uint32
	mu            sync.RWMutex
	stopped       error
	queue         *gatewayQueue
	suspension    *gatewaySuspension
	providerState EarlyMediaState
}

// startGateway owns the sole reads for this worker socket. interrupt is
// normally a deadline on the exact Frontend connection; parent closure must
// also close the connection. Cancellation has priority over queued frames.
func startGateway(ctx context.Context, callID string, read func() (rtcwire.Message, error), interrupt func()) *GatewayIngress {
	work, cancel := context.WithCancel(ctx)
	g := &GatewayIngress{ctx: work, cancel: cancel, callID: callID, queue: newGatewayQueue()}
	if interrupt != nil {
		context.AfterFunc(work, interrupt)
	}
	go g.readFrom(read)
	return g
}

func (g *GatewayIngress) Context() context.Context { return g.ctx }
func (g *GatewayIngress) Live() bool               { return g != nil && g.ctx.Err() == nil }
func (g *GatewayIngress) Close()                   { g.cancel() }

func (g *GatewayIngress) state() ingressPhase { return ingressPhase(g.phase.Load()) }
func (g *GatewayIngress) advance(from, to ingressPhase) bool {
	return g.Live() && g.phase.CompareAndSwap(uint32(from), uint32(to)) && g.Live()
}

func (g *GatewayIngress) stop(err error) {
	g.mu.Lock()
	if g.stopped == nil {
		g.stopped = err
	}
	g.mu.Unlock()
	g.cancel()
}

func (g *GatewayIngress) failure() error {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.stopped != nil {
		return g.stopped
	}
	if err := g.ctx.Err(); err != nil {
		return err
	}
	return io.EOF
}

// suspendPairMedia keeps the authenticated gateway reader alive during
// transport replacement. The connected actor must first stop and join its
// old media consumers. Only direct and exclusive pair media is handled;
// independent-group transactions cannot be replayed through this gap.
func (g *GatewayIngress) suspendPairMedia() (*gatewaySuspension, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.Live() || g.state() != ingressConnected || g.queue == nil || g.suspension != nil {
		return nil, ErrGatewayMediaSuspended
	}
	token := &gatewaySuspension{retired: g.queue}
	g.suspension, g.queue = token, nil
	close(token.retired.retired)
	return token, nil
}

// resumePairMedia atomically installs a fresh empty queue and returns the
// latest valid controls. The caller revalidates authorization independently
// and applies the returned controls before forwarding from the new queue.
func (g *GatewayIngress) resumePairMedia(token *gatewaySuspension) (EarlyMediaState, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.Live() || token == nil || g.suspension != token || g.queue != nil {
		return EarlyMediaState{}, ErrGatewayMediaSuspended
	}
	g.queue, g.suspension = newGatewayQueue(), nil
	return g.providerState, nil
}

func (g *GatewayIngress) frameQueue(m rtcwire.Message, connected bool) (*gatewayQueue, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch m.Type {
	case "whatsapp_audio_mute", "whatsapp_audio_unmute":
		g.providerState.observe(m, false)
	case "whatsapp_video_state":
		// A pre-connect camera hint is not a valid direct upgrade.
		if connected {
			g.providerState.observe(m, false)
		}
	}
	if g.queue != nil {
		return g.queue, nil
	}
	switch m.Type {
	case "whatsapp_audio_mute", "whatsapp_audio_unmute", "whatsapp_video_state",
		"whatsapp_audio", "whatsapp_video", "whatsapp_video_keyframe":
		return nil, nil
	default:
		// Never swallow invitation, roster, or participant transactions.
		return nil, ErrGatewayProtocol
	}
}

func (g *GatewayIngress) readFrom(read func() (rtcwire.Message, error)) {
	for g.ctx.Err() == nil {
		m, err := read()
		if err != nil {
			g.stop(err)
			return
		}
		if g.ctx.Err() != nil {
			return
		}
		if m.CallID != g.callID {
			g.stop(ErrGatewayProtocol)
			return
		}
		switch m.Type {
		case "ended", "hangup", "cancel", "reject":
			g.stop(ErrGatewayEnded)
			return
		case "error":
			g.stop(ErrGatewayProtocol)
			return
		}
		state := g.state()
		if state != ingressConnected {
			switch m.Type {
			case "whatsapp_video_keyframe", "whatsapp_video_state", "whatsapp_audio_mute", "whatsapp_audio_unmute":
			case "whatsapp_answered":
				if state != ingressRinging || !g.advance(ingressRinging, ingressJoining) {
					g.stop(ErrGatewayProtocol)
					return
				}
			default:
				g.stop(ErrGatewayProtocol)
				return
			}
			queue, e := g.frameQueue(m, false)
			if e != nil || queue == nil {
				g.stop(ErrGatewayProtocol)
				return
			}
			select {
			case queue.frames <- m:
			case <-queue.retired:
			case <-g.ctx.Done():
				return
			default:
				g.stop(ErrGatewayBacklog)
				return
			}
			continue
		}
		queue, e := g.frameQueue(m, true)
		if e != nil {
			g.stop(e)
			return
		}
		if queue == nil {
			continue
		}
		t := time.NewTimer(gatewayConnectedQueueBudget)
		select {
		case queue.frames <- m:
		case <-queue.retired:
		case <-g.ctx.Done():
			t.Stop()
			return
		case <-t.C:
			// A retired queue never ends the preserved gateway.
			g.mu.Lock()
			active := g.queue == queue
			if active && g.stopped == nil {
				g.stopped = ErrGatewayBacklog
				g.cancel()
			}
			g.mu.Unlock()
			if active {
				return
			}
		}
		t.Stop()
	}
}

func (g *GatewayIngress) Read(ctx context.Context) (rtcwire.Message, error) {
	return g.readWhile(ctx, nil)
}

var errGatewayReview = errors.New("recheck pending call admission")

// A periodic review competes with frames without canceling the reader.
// Canceling individual reads can consume a frame at the review boundary.
func (g *GatewayIngress) readWhile(ctx context.Context, review <-chan time.Time) (rtcwire.Message, error) {
	if !g.Live() {
		return rtcwire.Message{}, g.failure()
	}
	if err := ctx.Err(); err != nil {
		return rtcwire.Message{}, err
	}
	g.mu.RLock()
	queue := g.queue
	g.mu.RUnlock()
	if queue == nil {
		return rtcwire.Message{}, ErrGatewayMediaSuspended
	}
	select {
	case <-g.ctx.Done():
		return rtcwire.Message{}, g.failure()
	case <-ctx.Done():
		if !g.Live() {
			return rtcwire.Message{}, g.failure()
		}
		return rtcwire.Message{}, ctx.Err()
	case <-review:
		return rtcwire.Message{}, errGatewayReview
	case <-queue.retired:
		if !g.Live() {
			return rtcwire.Message{}, g.failure()
		}
		return rtcwire.Message{}, ErrGatewayMediaSuspended
	case m := <-queue.frames:
		if !g.Live() {
			return rtcwire.Message{}, g.failure()
		}
		if err := ctx.Err(); err != nil {
			return rtcwire.Message{}, err
		}
		select {
		case <-queue.retired:
			return rtcwire.Message{}, ErrGatewayMediaSuspended
		default:
			return m, nil
		}
	}
}
