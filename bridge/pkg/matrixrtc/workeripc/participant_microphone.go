//go:build livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller/liveopus"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type timedMicrophone interface {
	Ready() bool
	WriteTimedOpus([]byte, uint64, time.Duration, func() bool) error
	Close() error
}

type ParticipantMicrophoneSpec struct {
	CallID        string
	Generation    uint64
	Binding       rtcwire.ParticipantBinding
	SSRC          uint32
	ProviderClock uint32
	Bitrate       int
	Current       func() bool
}

func (s ParticipantMicrophoneSpec) valid() bool {
	r, k := uint32(s.Generation>>32), uint32(s.Generation)
	return s.CallID != "" && len(s.CallID) <= 256 && r != 0 && k != 0 && k <= r && s.Current != nil && s.Current() &&
		s.Binding.ParticipantID != "" && s.Binding.Device != "" && s.Binding.GhostMXID != "" && s.SSRC != 0 &&
		(s.ProviderClock == 16000 || s.ProviderClock == 48000)
}

// GoParticipantMicrophone encodes only one selected provider device for
// the independently admitted ghost. It never combines different WhatsApp
// participants or reuses a packetizer across an SSRC or source replacement.
type GoParticipantMicrophone struct {
	guards             [matrixFrameSamples]func() bool
	guardCount         int
	spec               ParticipantMicrophoneSpec
	tx                 timedMicrophone
	closed             atomic.Bool
	mu                 sync.Mutex
	enc                *liveopus.Encoder
	seen               bool
	last, expected     uint32
	ticks, firstSample uint64
	used               int
	buffer             [matrixFrameSamples]float32
	closeOnce          sync.Once
	closeErr           error
}

func NewGoParticipantMicrophone(s ParticipantMicrophoneSpec, room *sfuroom.Room, keys *mediakey.Scope, member mediakey.Binding) (*GoParticipantMicrophone, error) {
	if !s.valid() || room == nil || keys == nil || member.User != s.Binding.GhostMXID || !keys.IsLocal(member) {
		return nil, ErrAudioScope
	}
	if !liveopus.Available {
		return nil, ErrOpusUnavailable
	}
	m := &GoParticipantMicrophone{spec: s}
	enc, e := liveopus.NewEncoder(s.Bitrate)
	if e != nil {
		return nil, e
	}
	m.enc = enc
	p, e := room.PublishEncrypted(keys, sfuroom.PublishOptions{Source: sfuroom.Microphone, Current: m.live})
	if e != nil {
		enc.Close()
		return nil, e
	}
	m.tx = p
	return m, nil
}
func (m *GoParticipantMicrophone) live() bool {
	return m != nil && !m.closed.Load() && m.spec.Current()
}

func (m *GoParticipantMicrophone) Push(ctx context.Context, msg rtcwire.Message, frameCurrent func() bool) error {
	if !m.live() || ctx == nil || ctx.Err() != nil || frameCurrent == nil || !frameCurrent() {
		return ErrAudioScope
	}
	if msg.Type != "whatsapp_participant_audio" || msg.CallID != m.spec.CallID || msg.Generation != m.spec.Generation ||
		rtcwire.ValidateParticipantFrame(msg) != nil {
		return ErrAudioScope
	}
	src := msg.ParticipantSource
	if src.ParticipantID != m.spec.Binding.ParticipantID || src.Device != m.spec.Binding.Device ||
		src.SSRC != m.spec.SSRC || src.RTPClockRate != m.spec.ProviderClock {
		return ErrAudioScope
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	active := func() bool { return ctx.Err() == nil && m.live() && frameCurrent() }
	if !active() {
		return ErrAudioScope
	}
	if !m.tx.Ready() {
		return sfuroom.ErrTrackNotReady
	}
	raw := uint32(msg.Timestamp)
	if m.seen {
		delta := raw - m.last
		if delta == 0 || delta >= 1<<31 {
			return nil
		} // duplicate or reordered packet, no state change
		if delta > m.spec.ProviderClock*2 {
			return ErrAudioScope
		}
		m.ticks += uint64(delta) * opusRTPClock / uint64(m.spec.ProviderClock)
	}
	if src.Discontinuity || (m.seen && raw != m.expected) || !m.bufferCurrent() {
		m.clearBuffer()
		next, e := liveopus.NewEncoder(m.spec.Bitrate)
		if e != nil {
			return e
		}
		m.enc.Close()
		m.enc = next
	}
	m.seen, m.last = true, raw
	count := len(msg.Data) / 4
	m.expected = raw + uint32(count)*(m.spec.ProviderClock/bridgeAudioRate)
	for i := 0; i < count; i++ {
		if m.used == 0 {
			m.firstSample = m.ticks + uint64(i)*3
		}
		if m.used == 0 || i == 0 {
			m.guards[m.guardCount] = frameCurrent
			m.guardCount++
		}
		m.buffer[m.used] = math.Float32frombits(binary.LittleEndian.Uint32(msg.Data[4*i : 4*i+4]))
		m.used++
		if m.used < matrixFrameSamples {
			continue
		}
		if !active() || !m.bufferCurrent() {
			m.clearBuffer()
			return ErrAudioScope
		}
		pkt, e := m.enc.Encode(m.buffer[:])
		if e != nil {
			m.clearBuffer()
			return e
		}
		sendCurrent := func() bool { return active() && m.bufferCurrent() }
		e = m.tx.WriteTimedOpus(pkt, m.firstSample, matrixFrameDuration, sendCurrent)
		effective := sendCurrent()
		m.clearBuffer()
		if e != nil {
			// Guarded egress may be declined before any write. Reset this
			// prediction chain if the call itself is still current.
			if m.live() && !effective && errors.Is(e, sfuroom.ErrEgressRevoked) {
				next, resetErr := liveopus.NewEncoder(m.spec.Bitrate)
				if resetErr == nil {
					m.enc.Close()
					m.enc = next
					return ErrAudioScope
				}
			}
			m.closed.Store(true)
			return errors.Join(ErrAudioScope, e)
		}
	}
	return nil
}

func (m *GoParticipantMicrophone) bufferCurrent() bool {
	for _, g := range m.guards[:m.guardCount] {
		if !g() {
			return false
		}
	}
	return true
}
func (m *GoParticipantMicrophone) clearBuffer() {
	clear(m.buffer[:])
	clear(m.guards[:m.guardCount])
	m.used, m.guardCount = 0, 0
}
func (m *GoParticipantMicrophone) Close() error {
	if m == nil {
		return nil
	}
	m.closeOnce.Do(func() {
		m.closed.Store(true)
		m.mu.Lock()
		m.clearBuffer()
		m.enc.Close()
		m.mu.Unlock()
		m.closeErr = m.tx.Close()
	})
	return m.closeErr
}
