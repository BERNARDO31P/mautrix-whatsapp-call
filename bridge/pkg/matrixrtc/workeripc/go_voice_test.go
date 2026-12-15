//go:build livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"math"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type voiceLoopback struct {
	current   atomic.Bool
	frames    chan sfuroom.ReceivedFrame
	peer      mediakey.Binding
	timestamp uint32
}

func (l *voiceLoopback) Ready() bool { return l.current.Load() }
func (l *voiceLoopback) Live() bool  { return l.current.Load() }
func (l *voiceLoopback) WriteSample(data []byte, duration time.Duration, _ *uint8) error {
	if !l.current.Load() || duration != 20*time.Millisecond {
		return ErrAudioScope
	}
	l.frames <- sfuroom.ReceivedFrame{Peer: l.peer, Source: sfuroom.Microphone, Codec: mediakey.Opus,
		RTPTimestamp: l.timestamp, Data: append([]byte(nil), data...)}
	l.timestamp += 960
	return nil
}
func (l *voiceLoopback) ReadFrame(ctx context.Context) (sfuroom.ReceivedFrame, error) {
	select {
	case f := <-l.frames:
		return f, nil
	case <-ctx.Done():
		return sfuroom.ReceivedFrame{}, ctx.Err()
	}
}

func TestGoVoiceRouteConnectsNativePCMToScopedSFUAudioAndBridgeWire(t *testing.T) {
	let := &voiceLoopback{frames: make(chan sfuroom.ReceivedFrame, 8), peer: mediakey.Binding{User: "@peer:example.invalid", Member: "pinned", JoinEpoch: 19}}
	let.current.Store(true)
	audio, err := NewAudioBridge(24000, let.current.Load)
	if err != nil {
		t.Fatal(err)
	}
	v := &GoVoice{callID: "call", active: let.current.Load, audio: audio, tx: let, rx: let, expectedPeer: let.peer}
	defer v.Close()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- v.ForwardMatrixPCM(ctx, rtcwire.NewPeer(left, left)) }()
	samples := make([]float32, rtcwire.AudioSamples)
	for i := range samples {
		samples[i] = 0.2 * float32(math.Sin(float64(i)*0.13))
	}
	wire, err := rtcwire.EncodePCM(samples)
	if err != nil {
		t.Fatal(err)
	}
	if err = v.PushWhatsAppPCM(ctx, rtcwire.Message{Type: "whatsapp_audio", CallID: "call", Data: wire}); err != nil {
		t.Fatal(err)
	}
	if err = right.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	frame, err := rtcwire.Read(right)
	if err != nil || frame.Type != "matrix_audio" || frame.CallID != "call" || len(frame.Data) != rtcwire.AudioBytes {
		t.Fatalf("voice lane no longer speaks existing RTC wire: %v", err)
	}
	let.current.Store(false)
	if err = v.PushWhatsAppPCM(ctx, rtcwire.Message{Type: "whatsapp_audio", CallID: "call", Data: wire}); !errors.Is(err, ErrAudioScope) {
		t.Fatal("retired scope still encoded media")
	}
	cancel()
	if err = <-done; !errors.Is(err, context.Canceled) && !errors.Is(err, ErrAudioScope) {
		t.Fatalf("obsolete source did not stop: %v", err)
	}
}
