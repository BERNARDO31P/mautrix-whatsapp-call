package workeripc

import (
	"context"
	"sync"
	"sync/atomic"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

type groupPublisherGeneration struct {
	sink     GroupPublisher // nil only for a deliberate media gap
	usable   func() bool    // optional independently fenced physical transport
	controls atomic.Int32   // pending ordered controls, or -1 once frozen
}

func (p *groupPublisherGeneration) live() bool {
	return p != nil && p.sink != nil && p.controls.Load() >= 0 && (p.usable == nil || p.usable())
}

func (p *groupPublisherGeneration) enqueueControl() bool {
	for {
		n := p.controls.Load()
		if n < 0 {
			return false
		}
		if p.controls.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (p *groupPublisherGeneration) finishControl() {
	p.controls.Add(-1)
}

// groupTransportPublisher keeps the independently admitted ghost stable
// while fencing individual physical publishers. Queued media must pin the
// generation at ingress, not look up the replacement at delivery time.
type groupTransportPublisher struct {
	ghost   string
	current atomic.Pointer[groupPublisherGeneration]
	journal atomic.Pointer[groupControlJournal]
	mu      sync.Mutex
	closed  bool
}

func newGroupTransportPublisher(sink GroupPublisher) *groupTransportPublisher {
	return newGroupTransportPublisherGuarded(sink, nil)
}

func newGroupTransportPublisherGuarded(sink GroupPublisher, usable func() bool) *groupTransportPublisher {
	slot := &groupTransportPublisher{ghost: sink.GhostIdentity()}
	slot.current.Store(&groupPublisherGeneration{sink: sink, usable: usable})
	return slot
}

func (g *groupTransportPublisher) GhostIdentity() string { return g.ghost }

func (g *groupTransportPublisher) HandleGroupFrame(ctx context.Context, m rtcwire.Message, guard func() bool) error {
	p := g.current.Load()
	if !p.live() || guard == nil {
		return ErrGroupPublication
	}
	current := func() bool { return g.current.Load() == p && p.live() && guard() }
	if !current() {
		return ErrGroupPublication
	}
	return p.sink.HandleGroupFrame(ctx, m, current)
}

// suspend retires all queued and in-flight grants before closing the old
// physical publisher. No caller can replace an old or failed generation.
func (g *groupTransportPublisher) suspend(expected *groupPublisherGeneration) (*groupPublisherGeneration, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || expected == nil || expected.sink == nil || g.current.Load() != expected || !expected.controls.CompareAndSwap(0, -1) {
		return nil, ErrGroupPublication
	}
	gap := &groupPublisherGeneration{}
	g.current.Store(gap)
	if err := expected.sink.Close(); err != nil {
		g.closed = true
		g.current.Store(nil)
		return nil, err
	}
	return gap, nil
}

// restore consumes exactly one successful suspension. The caller owns the
// candidate and must close it if the local authority has already been lost.
func (g *groupTransportPublisher) restore(gap *groupPublisherGeneration, sink GroupPublisher, admitted func() bool) bool {
	return g.restoreGuarded(gap, sink, admitted, nil)
}

func (g *groupTransportPublisher) restoreGuarded(gap *groupPublisherGeneration, sink GroupPublisher, admitted, usable func() bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || gap == nil || gap.sink != nil || sink == nil || sink.GhostIdentity() != g.ghost ||
		g.current.Load() != gap || admitted == nil || !admitted() {
		return false
	}
	generation := &groupPublisherGeneration{sink: sink, usable: usable}
	if !generation.live() {
		return false
	}
	g.current.Store(generation)
	return true
}

func (g *groupTransportPublisher) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil
	}
	g.closed = true
	if p := g.current.Swap(nil); p != nil && p.sink != nil {
		return p.sink.Close()
	}
	return nil
}
