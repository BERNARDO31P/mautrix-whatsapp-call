//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/liveopus"
)

type providerMicFixture struct {
	guard         func() bool
	muted, closed bool
	sent          [][]byte
}

func (m *providerMicFixture) Ready() bool            { return m.guard() && !m.muted && !m.closed }
func (m *providerMicFixture) MutePermanently() error { m.muted = true; return nil }
func (m *providerMicFixture) WriteSampleIfCurrent(b []byte, _ time.Duration, _ *uint8, guard func() bool) error {
	if !m.Ready() || !guard() {
		return ErrConnectedMedia
	}
	m.sent = append(m.sent, append([]byte(nil), b...))
	return nil
}
func (m *providerMicFixture) Close() error { m.closed = true; return nil }

func TestProviderMicrophoneReplacesRealOpusEncoderAndRetransmitGenerationOnMute(t *testing.T) {
	var tracks []*providerMicFixture
	mic, err := newGoProviderMicrophone("call", 32000, func() bool { return true }, func(guard func() bool) (providerMicTrack, error) {
		p := &providerMicFixture{guard: guard}
		tracks = append(tracks, p)
		return p, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mic.Close()
	ctx := context.Background()
	a := new(atomic.Bool)
	a.Store(true)
	if err = mic.Apply(ctx, false, a.Load); err != nil || !mic.Ready(false) {
		t.Fatal(err)
	}
	if err = mic.Push(ctx, connectedProviderFixture("whatsapp_audio"), a.Load); err != nil || len(tracks[0].sent) == 0 {
		t.Fatal(err)
	}
	decoder, err := liveopus.NewDecoder()
	if err != nil {
		t.Fatal(err)
	}
	defer decoder.Close()
	for _, packet := range tracks[0].sent {
		if _, err = decoder.Decode(packet); err != nil {
			t.Fatal("encoded fixture is not native-decodable Opus", err)
		}
	}
	a.Store(false)
	if tracks[0].guard() {
		t.Fatal("old RTP/NACK remained permitted before async unpublish")
	}
	b := new(atomic.Bool)
	b.Store(true)
	if err = mic.Apply(ctx, true, b.Load); err != nil || !mic.Ready(true) {
		t.Fatal(err)
	}
	if !tracks[0].closed || !tracks[1].muted || mic.Push(ctx, connectedProviderFixture("whatsapp_audio"), b.Load) == nil {
		t.Fatal("mute retained old publisher or leaked PCM")
	}
	b.Store(false)
	if err = mic.Apply(ctx, false, func() bool { return true }); err != nil || !mic.Ready(false) {
		t.Fatal(err)
	}
	if !tracks[1].closed || tracks[0].guard() || tracks[1].guard() || len(tracks) != 3 {
		t.Fatal("unmute revived an old publication")
	}
}
