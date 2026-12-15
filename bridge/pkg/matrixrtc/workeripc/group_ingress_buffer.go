package workeripc

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

const groupIngressCapacity = 96
const groupIngressControlReserve = 32

type groupIngressFrame struct {
	msg     rtcwire.Message
	order   uint64
	arrived time.Time
	bytes   int64
}

type groupIngressSource struct {
	epoch               uint64
	participant, device string
	audio               bool
}

// groupIngressBuffer admits a bounded burst from all independent group
// publishers. Control always keeps its order and reserve. Packet loss
// creates a per-source discontinuity; it cannot leave a stale video GOP active.
type groupIngressBuffer struct {
	in    chan groupIngressFrame
	out   chan rtcwire.Message
	bytes atomic.Int64
	next  uint64 // sole gateway reader owns submit
	mu    sync.Mutex
	gaps  map[groupIngressSource]uint64
}

func newGroupIngressBuffer() *groupIngressBuffer {
	return &groupIngressBuffer{in: make(chan groupIngressFrame, groupIngressCapacity), out: make(chan rtcwire.Message),
		gaps: make(map[groupIngressSource]uint64)}
}

func ingressGroupSource(m rtcwire.Message) groupIngressSource {
	s := m.ParticipantSource
	return groupIngressSource{m.Generation, s.ParticipantID, s.Device, m.Type == "whatsapp_participant_audio"}
}

func (b *groupIngressBuffer) mark(key groupIngressSource, order uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.gaps[key] == 0 && len(b.gaps) >= groupIngressCapacity*2 {
		return false
	}
	b.gaps[key] = max(order, b.gaps[key])
	return true
}

func (b *groupIngressBuffer) submit(m rtcwire.Message) error {
	if b.next == math.MaxUint64 {
		return ErrGatewayBacklog
	}
	b.next++
	f := groupIngressFrame{msg: m, order: b.next, arrived: time.Now()}
	switch m.Type {
	case "whatsapp_participant_audio", "whatsapp_participant_video":
		if rtcwire.ValidateParticipantFrame(m) != nil {
			return ErrGatewayProtocol
		}
		f.bytes = int64(len(m.Data))
		if len(b.in) >= cap(b.in)-groupIngressControlReserve {
			if !b.mark(ingressGroupSource(m), f.order) {
				return ErrGatewayBacklog
			}
			return nil
		}
		if b.bytes.Add(f.bytes) > groupMediaBytes {
			b.bytes.Add(-f.bytes)
			if !b.mark(ingressGroupSource(m), f.order) {
				return ErrGatewayBacklog
			}
			return nil
		}
	}
	select {
	case b.in <- f:
		return nil
	default:
		b.bytes.Add(-f.bytes)
		return ErrGatewayBacklog
	}
}

// take is separated from forwarding for deterministic pressure tests.
// Its outbound lifetime starts at the sole reader, not at later dispatch.
func (b *groupIngressBuffer) take(f groupIngressFrame) (rtcwire.Message, bool, error) {
	m := f.msg
	if f.bytes == 0 {
		if m.Type == "whatsapp_participant_epoch" && m.State == 0 {
			b.mu.Lock()
			for k := range b.gaps {
				if k.epoch == m.Generation {
					delete(b.gaps, k)
				}
			}
			b.mu.Unlock()
		}
		return m, true, nil
	}
	key := ingressGroupSource(m)
	if time.Since(f.arrived) >= groupFrameBudget {
		if !b.mark(key, f.order) {
			return rtcwire.Message{}, false, ErrGatewayBacklog
		}
		return rtcwire.Message{}, false, nil
	}
	b.mu.Lock()
	last := b.gaps[key]
	if last >= f.order {
		// A newer loss occurred while this packet was waiting; drop the
		// old prefix and force the next usable source frame to reset.
		b.mu.Unlock()
		return rtcwire.Message{}, false, nil
	}
	if last != 0 {
		changed := *m.ParticipantSource
		changed.Discontinuity = true
		m.ParticipantSource = &changed
		delete(b.gaps, key)
	}
	b.mu.Unlock()
	return m, true, nil
}

func (b *groupIngressBuffer) run(ctx context.Context) error {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case f := <-b.in:
			m, keep, e := b.take(f)
			if e != nil || !keep {
				b.bytes.Add(-f.bytes)
				if e != nil {
					return e
				}
				continue
			}
			var expires <-chan time.Time
			if f.bytes > 0 {
				timer.Reset(time.Until(f.arrived.Add(groupFrameBudget)))
				expires = timer.C
			}
			select {
			case <-ctx.Done():
				if f.bytes > 0 {
					timer.Stop()
				}
				b.bytes.Add(-f.bytes)
				return ctx.Err()
			case <-expires:
				if !b.mark(ingressGroupSource(m), f.order) {
					b.bytes.Add(-f.bytes)
					return ErrGatewayBacklog
				}
			case b.out <- m:
				if f.bytes > 0 {
					timer.Stop()
				}
			}
			b.bytes.Add(-f.bytes)
		}
	}
}
