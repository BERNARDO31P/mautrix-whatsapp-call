package meowcaller

import (
	"errors"
	"fmt"
	"sync"
)

// relayChannel is one open relay media channel.
type relayChannel interface {
	Send(packet []byte) (int, error)
	Recv(buf []byte) (int, error)
	BufferedAmount() uint64
	Close() error
}

// relayLink is the media loop's relay channel. A group relay migration swaps
// the channel underneath it while the senders and the receive loop keep going.
type relayLink struct {
	mu       sync.RWMutex
	sendMu   sync.Mutex
	ch       relayChannel
	endpoint *relayEndpoint
	swaps    uint64
	closed   bool
}

func newRelayLink(ch relayChannel, endpoint *relayEndpoint) *relayLink {
	return &relayLink{ch: ch, endpoint: endpoint}
}

func (l *relayLink) current() (relayChannel, uint64, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.ch, l.swaps, !l.closed
}

// A response to a received packet must not be submitted to another allocation.
var errRelayGenerationChanged = errors.New("meowcaller: relay generation changed")

// Limit application bytes accepted by Pion's non-blocking SCTP stream. Keep
// headroom for paced audio and relay control when video is producing a burst.
const (
	relayVideoQueueLimit   = 128 * 1024
	relayAudioQueueLimit   = 160 * 1024
	relayControlQueueLimit = 192 * 1024
)

var (
	errRelayMediaCongested   = errors.New("meowcaller: relay media queue full")
	errRelayControlCongested = errors.New("meowcaller: relay control queue full")
)

// The check and non-blocking submission are serialized across media classes,
// not with channel replacement or shutdown. Once a write starts, never replay
// it to a different allocation, even when the original is concurrently closed.
func (l *relayLink) write(packet []byte, generation *uint64, limit uint64, overflow error) (int, error) {
	l.sendMu.Lock()
	defer l.sendMu.Unlock()
	ch, swaps, open := l.current()
	if !open {
		return 0, fmt.Errorf("meowcaller: relay link closed")
	}
	if generation != nil && swaps != *generation {
		return 0, errRelayGenerationChanged
	}
	queued := ch.BufferedAmount()
	if queued >= limit || uint64(len(packet)) > limit-queued {
		return 0, overflow
	}
	return ch.Send(packet)
}

func (l *relayLink) Send(packet []byte) (int, error) {
	return l.write(packet, nil, relayControlQueueLimit, errRelayControlCongested)
}

func (l *relayLink) sendForGeneration(packet []byte, generation uint64) (int, error) {
	return l.write(packet, &generation, relayControlQueueLimit, errRelayControlCongested)
}

// Feedback is optional; do not wait behind another send while holding the
// receive-owner fences. Prepare SRTCP only for the exact current allocation.
func (l *relayLink) enqueueVideoFeedback(generation uint64, packet func() ([]byte, error)) error {
	if !l.sendMu.TryLock() {
		return errRelayControlCongested
	}
	defer l.sendMu.Unlock()
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed || l.swaps != generation {
		return errRelayGenerationChanged
	}
	if l.ch.BufferedAmount() >= relayControlQueueLimit {
		return errRelayControlCongested
	}
	data, err := packet()
	if err != nil {
		return err
	}
	if queued := l.ch.BufferedAmount(); queued >= relayControlQueueLimit || uint64(len(data)) > relayControlQueueLimit-queued {
		return errRelayControlCongested
	}
	_, err = l.ch.Send(data)
	return err
}

func (l *relayLink) sendAudio(packet []byte) (int, error) {
	return l.write(packet, nil, relayAudioQueueLimit, errRelayMediaCongested)
}

func (l *relayLink) sendVideoForGeneration(packet []byte, generation uint64) (int, error) {
	return l.write(packet, &generation, relayVideoQueueLimit, errRelayMediaCongested)
}

// Recv reads from the current channel, moving on to the replacement when the
// channel it was reading from is swapped out.
func (l *relayLink) Recv(buf []byte) (int, error) {
	n, _, err := l.recvGeneration(buf)
	return n, err
}

// Return the generation of the channel that supplied this packet, not the
// generation observed after reading. The consumer may reject superseded data.
func (l *relayLink) recvGeneration(buf []byte) (int, uint64, error) {
	for {
		ch, swaps, open := l.current()
		if !open {
			return 0, swaps, fmt.Errorf("meowcaller: relay link closed")
		}
		n, err := ch.Recv(buf)
		_, currentGeneration, stillOpen := l.current()
		if !stillOpen {
			return 0, swaps, fmt.Errorf("meowcaller: relay link closed")
		}
		if currentGeneration != swaps {
			continue
		}
		return n, swaps, err
	}
}

func (l *relayLink) BufferedAmount() uint64 {
	ch, _, open := l.current()
	if !open {
		return 0
	}
	return ch.BufferedAmount()
}

// Endpoint is the relay endpoint the current channel is connected to.
func (l *relayLink) Endpoint() *relayEndpoint {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.endpoint
}

// Close closes the current channel and ends the link: a reader sees the error
// instead of waiting for a replacement.
func (l *relayLink) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	ch := l.ch
	l.mu.Unlock()
	return abortRelayChannel(ch)
}

// swap installs a replacement channel connected to endpoint and closes the one
// it retires. It fails, leaving the replacement to the caller, once the link
// has been closed.
func (l *relayLink) swap(ch relayChannel, endpoint *relayEndpoint) error {
	retired, err := l.install(ch, endpoint)
	if err != nil {
		return err
	}
	_ = abortRelayChannel(retired)
	return nil
}

// install performs only the ownership transfer. The caller disposes of the
// retired channel after releasing any call or allocation locks.
func (l *relayLink) install(ch relayChannel, endpoint *relayEndpoint) (relayChannel, error) {
	return l.installWithRegistration(ch, endpoint, nil)
}

// Registration is local bookkeeping only. Complete it before making the new
// channel visible to the reader. The callback must not perform I/O or call link methods.
func (l *relayLink) installWithRegistration(ch relayChannel, endpoint *relayEndpoint, register func(uint64)) (relayChannel, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, fmt.Errorf("meowcaller: relay link closed during migration")
	}
	retired := l.ch
	l.ch = ch
	l.endpoint = endpoint
	l.swaps++
	if register != nil {
		register(l.swaps)
	}
	return retired, nil
}

func (l *relayLink) generation() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.swaps
}

// Abort the underlying transport before protocol teardown when available.
func abortRelayChannel(ch relayChannel) error {
	if abortable, ok := ch.(interface{ Abort() error }); ok {
		return abortable.Abort()
	}
	return ch.Close()
}
