//go:build livekit_pinned && liveopus && cgo

package workeripc

import (
	"bytes"
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/liveopus"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type participantMicFixture struct {
	packets [][]byte
	clocks  []uint64
	closed  bool
	skip    bool
}

func (p *participantMicFixture) Ready() bool  { return !p.closed }
func (p *participantMicFixture) Close() error { p.closed = true; return nil }
func (p *participantMicFixture) WriteTimedOpus(b []byte, ticks uint64, d time.Duration, live func() bool) error {
	if !live() || p.skip {
		return sfuroom.ErrEgressRevoked
	}
	if d != 20*time.Millisecond {
		return ErrAudioScope
	}
	p.packets = append(p.packets, bytes.Clone(b))
	p.clocks = append(p.clocks, ticks)
	return nil
}

func TestGoParticipantMicrophoneUsesOnlySelectedSourceAndNeverSplicesAcrossGap(t *testing.T) {
	ctx := context.Background()
	const gen = uint64(18)<<32 | 9
	b := rtcwire.ParticipantBinding{ParticipantID: "participant", Device: "pinned-device", GhostMXID: "@ghost:example.invalid"}
	var current atomic.Bool
	current.Store(true)
	enc, e := liveopus.NewEncoder(24000)
	if e != nil {
		t.Fatal(e)
	}
	tx := &participantMicFixture{}
	m := &GoParticipantMicrophone{spec: ParticipantMicrophoneSpec{
		CallID: "group", Generation: gen, Binding: b, SSRC: 24, ProviderClock: 48000, Bitrate: 24000, Current: current.Load,
	}, enc: enc, tx: tx}
	defer m.Close()
	msg := func(ts uint64, n int, ssrc uint32, disc bool) rtcwire.Message {
		samples := make([]float32, n)
		for i := range samples {
			samples[i] = 0.12 * float32(math.Sin(float64(i)*0.17))
		}
		data, e := rtcwire.EncodeParticipantPCM(samples)
		if e != nil {
			t.Fatal(e)
		}
		return rtcwire.Message{Type: "whatsapp_participant_audio", CallID: "group", Group: true, Generation: gen, Timestamp: ts, Data: data,
			ParticipantSource: &rtcwire.ParticipantSource{ParticipantID: b.ParticipantID, Device: b.Device, SSRC: ssrc, SampleRate: 16000, RTPClockRate: 48000, Discontinuity: disc}}
	}
	if e = m.Push(ctx, msg(11, 321, 25, false), current.Load); !errors.Is(e, ErrAudioScope) {
		t.Fatal("misbound provider SSRC entered the microphone")
	}
	if e = m.Push(ctx, msg(0, 200, 24, false), current.Load); e != nil || len(tx.packets) != 0 {
		t.Fatal("partial block was sent as complete audio")
	}
	if e = m.Push(ctx, msg(3000, 130, 24, true), current.Load); e != nil || len(tx.packets) != 0 {
		t.Fatal("pre-gap samples were spliced into post-gap audio")
	}
	if e = m.Push(ctx, msg(3390, 510, 24, false), current.Load); e != nil || len(tx.packets) != 2 ||
		tx.clocks[0] != 3000 || tx.clocks[1] != 3960 {
		t.Fatalf("wrong Opus packetization or post-gap clocks: %v, %v", tx.clocks, e)
	}
	dec, e := liveopus.NewDecoder()
	if e != nil {
		t.Fatal(e)
	}
	defer dec.Close()
	for _, p := range tx.packets {
		clear, e := dec.Decode(p)
		if e != nil || len(clear) != 320 {
			t.Fatalf("native codec did not decode the expected Opus sample count: %v", e)
		}
	}
	if e = m.Push(ctx, msg(3390, 960, 24, false), current.Load); e != nil || len(tx.packets) != 2 {
		t.Fatal("duplicate provider PCM advanced the encoder")
	}
	current.Store(false)
	if e = m.Push(ctx, msg(6000, 960, 24, true), current.Load); !errors.Is(e, ErrAudioScope) || len(tx.packets) != 2 {
		t.Fatal("retired participant continued to publish audio")
	}
}

func TestGoParticipantMicrophoneDoesNotBorrowNewGuardForBufferedSamples(t *testing.T) {
	ctx := context.Background()
	b := rtcwire.ParticipantBinding{ParticipantID: "speaker", Device: "provider-device", GhostMXID: "@g:matrix.invalid"}
	const epoch = uint64(2)<<32 | 1
	tx := &participantMicFixture{}
	enc, e := liveopus.NewEncoder(24000)
	if e != nil {
		t.Fatal(e)
	}
	m := &GoParticipantMicrophone{spec: ParticipantMicrophoneSpec{CallID: "c", Generation: epoch, Binding: b, SSRC: 14, ProviderClock: 48000,
		Bitrate: 24000, Current: func() bool { return true }}, tx: tx, enc: enc}
	defer m.Close()
	message := func(tick uint32, n int) rtcwire.Message {
		bits, e := rtcwire.EncodeParticipantPCM(make([]float32, n))
		if e != nil {
			t.Fatal(e)
		}
		return rtcwire.Message{Type: "whatsapp_participant_audio", CallID: "c", Generation: epoch, Group: true, Timestamp: uint64(tick), Data: bits,
			ParticipantSource: &rtcwire.ParticipantSource{ParticipantID: b.ParticipantID, Device: b.Device, SampleRate: 16000, RTPClockRate: 48000, SSRC: 14}}
	}
	var first atomic.Bool
	first.Store(true)
	if e = m.Push(ctx, message(0, 200), first.Load); e != nil {
		t.Fatal(e)
	}
	first.Store(false)
	if e = m.Push(ctx, message(600, 200), func() bool { return true }); e != nil || len(tx.packets) != 0 {
		t.Fatal("old PCM was released by a newer frame's approval")
	}
	if e = m.Push(ctx, message(1200, 120), func() bool { return true }); e != nil || len(tx.packets) != 1 || tx.clocks[0] != 600 {
		t.Fatalf("new packet boundaries were not preserved: %v", e)
	}
}
