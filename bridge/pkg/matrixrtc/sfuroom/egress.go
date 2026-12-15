//go:build livekit_pinned

package sfuroom

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

var ErrEgressRevoked = errors.New("MatrixRTC outbound media scope is no longer current")

const maxLocalStreamBindings = 128

type senderBinding struct {
	id   string
	ssrc uint32
}

type egressGate struct {
	mu      sync.RWMutex
	closed  bool
	streams map[senderBinding]*senderPermit
}

type senderPermit struct {
	gate    *egressGate
	current func() bool
	bound   atomic.Bool
	revoked atomic.Bool
	key     senderBinding // written and accessed only under gate.mu
}

func (g *egressGate) permit(current func() bool) *senderPermit {
	return &senderPermit{gate: g, current: current}
}

func (p *senderPermit) live() bool {
	return p != nil && !p.revoked.Load() && p.current != nil && p.current()
}

func (p *senderPermit) bind(ctx webrtc.TrackLocalContext) error {
	if ctx == nil || !p.live() || !p.bound.CompareAndSwap(false, true) {
		return ErrEgressRevoked
	}
	key := senderBinding{id: ctx.ID(), ssrc: uint32(ctx.SSRC())}
	g := p.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	if key.id == "" || key.ssrc == 0 || g.closed || len(g.streams) >= maxLocalStreamBindings || g.streams[key] != nil || !p.live() {
		p.revoked.Store(true)
		return ErrEgressRevoked
	}
	if g.streams == nil {
		g.streams = make(map[senderBinding]*senderPermit)
	}
	p.key = key
	g.streams[key] = p
	return nil
}

func (p *senderPermit) retire() {
	p.revoked.Store(true)
	p.gate.mu.Lock()
	defer p.gate.mu.Unlock()
	if p.gate.streams[p.key] == p {
		delete(p.gate.streams, p.key)
	}
}

func (g *egressGate) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	for _, permit := range g.streams {
		permit.revoked.Store(true)
	}
	clear(g.streams)
}

func (g *egressGate) NewInterceptor(string) (interceptor.Interceptor, error) {
	return &protectedSender{owner: g}, nil
}

type protectedSender struct {
	interceptor.NoOp
	owner *egressGate
}

func (i *protectedSender) BindLocalStream(info *interceptor.StreamInfo, next interceptor.RTPWriter) interceptor.RTPWriter {
	var permit *senderPermit
	if info != nil {
		key := senderBinding{id: info.ID, ssrc: info.SSRC}
		i.owner.mu.RLock()
		permit = i.owner.streams[key]
		i.owner.mu.RUnlock()
	}
	// SDK registers custom factories first. Pion binds each writer in that
	// order, so this layer is closest to SRTP, including packet retransmits
	// requested by later NACK responders. Capture the specific bound permit;
	// even a later registration of the same sender/SSRC cannot reopen it.
	return interceptor.RTPWriterFunc(func(header *rtp.Header, payload []byte, attrs interceptor.Attributes) (int, error) {
		if header == nil || next == nil || !permit.live() {
			return 0, ErrEgressRevoked
		}
		return next.Write(header, payload, attrs)
	})
}
