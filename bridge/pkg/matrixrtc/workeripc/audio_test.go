package workeripc

import (
	"context"
	"errors"
	"math"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/liveopus"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

type fixtureEncoder struct {
	lengths []int
}

func (e *fixtureEncoder) Encode(samples []float32) ([]byte, error) {
	e.lengths = append(e.lengths, len(samples))
	return []byte{byte(len(e.lengths))}, nil
}
func (e *fixtureEncoder) Close() {}

type fixtureDecoder struct{}

func (fixtureDecoder) Decode(packet []byte) ([]float32, error) {
	if len(packet) != 1 || packet[0] == 0 {
		return nil, rtcwire.ErrBadAudio
	}
	pcm := make([]float32, matrixFrameSamples)
	for i := range pcm {
		pcm[i] = float32(packet[0]) / 50
	}
	return pcm, nil
}
func (fixtureDecoder) Close() {}

func TestAudioTimestampGapDropsPartialOldParticipantAudio(t *testing.T) {
	a := &AudioBridge{dec: fixtureDecoder{}, current: func() bool { return true }}
	defer a.Close()
	for _, frame := range []struct {
		ts     uint32
		sample byte
	}{{0, 1}, {960, 1}, {2880, 20}, {3840, 20}} {
		got, err := a.DecodeMatrixAudio([]byte{frame.sample}, frame.ts)
		if err != nil || len(got) != 0 {
			t.Fatal("partial PCM escaped")
		}
	}
	if got, err := a.DecodeMatrixAudio([]byte{1}, 960); err != nil || len(got) != 0 {
		t.Fatal("delayed timestamp fit next source window")
	}
	got, err := a.DecodeMatrixAudio([]byte{20}, 4800)
	if err != nil || len(got) != 1 {
		t.Fatal("new continuous audio did not produce one wire frame")
	}
	pcm, err := rtcwire.DecodePCM(got[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, sample := range pcm {
		if sample != float32(20)/50 {
			t.Fatal("stale PCM was mixed with the replacement interval")
		}
	}
	a.Close()
	if _, err = a.DecodeMatrixAudio([]byte{20}, 5760); !errors.Is(err, ErrAudioScope) {
		t.Fatal("retired decoder reopened")
	}
}

func TestAudioWireRejectsWrongCallAndRechecksBetweenPackets(t *testing.T) {
	var enabled atomic.Bool
	enabled.Store(true)
	enc := new(fixtureEncoder)
	a := &AudioBridge{enc: enc, current: enabled.Load}
	defer a.Close()
	data, _ := rtcwire.EncodePCM(make([]float32, rtcwire.AudioSamples))
	msg := rtcwire.Message{CallID: "voice", Type: "whatsapp_audio", Data: data}
	if err := a.EncodeWhatsAppAudio(context.Background(), "other", msg, func([]byte, time.Duration) error {
		t.Fatal("wrong call reached media publication")
		return nil
	}); !errors.Is(err, rtcwire.ErrBadAudio) {
		t.Fatal("wrong call not rejected")
	}
	emits := 0
	err := a.EncodeWhatsAppAudio(context.Background(), "voice", msg, func(p []byte, d time.Duration) error {
		if len(p) != 1 || d != 20*time.Millisecond {
			t.Fatal("invalid Opus frame duration")
		}
		emits++
		enabled.Store(false)
		return nil
	})
	if !errors.Is(err, ErrAudioScope) || emits != 1 || len(enc.lengths) != 3 {
		t.Fatal("scope change did not fence queued frames")
	}
	for _, n := range enc.lengths {
		if n != matrixFrameSamples {
			t.Fatal("unexpected input frame length")
		}
	}
}

func TestNativeGoOpusFromWhatsAppWireAndBackToExistingPCMProtocol(t *testing.T) {
	if !liveopus.Available {
		t.Skip("requires pinned native liveopus build")
	}
	a, err := NewAudioBridge(24000, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if ver := liveopus.Version(); ver != "libopus 1.6.1" {
		t.Fatalf("fixture needs exact native Opus 1.6.1, got %q", ver)
	}
	input := make([]float32, rtcwire.AudioSamples)
	for i := range input {
		input[i] = 0.25 * float32(math.Sin(float64(i)*0.094))
	}
	data, _ := rtcwire.EncodePCM(input)
	var packets [][]byte
	if err = a.EncodeWhatsAppAudio(context.Background(), "voice", rtcwire.Message{CallID: "voice", Type: "whatsapp_audio", Data: data}, func(p []byte, d time.Duration) error {
		if d != 20*time.Millisecond {
			t.Fatal("wrong packet duration")
		}
		packets = append(packets, p)
		return nil
	}); err != nil || len(packets) != 3 {
		t.Fatal("native Opus publication did not encode 3 samples")
	}
	one, two := net.Pipe()
	defer one.Close()
	defer two.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		peer := rtcwire.NewPeer(one, one)
		// Test wrapping RTP timestamps; timestamps advance by 960 per Opus packet.
		for i, packet := range packets {
			if err := a.SendMatrixAudio(ctx, peer, "voice", packet, uint32(0xfffffc40)+uint32(i)*960); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	if err = two.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	out, err := rtcwire.Read(two)
	if err != nil || out.Type != "matrix_audio" || out.CallID != "voice" {
		t.Fatalf("wrong bridge wire reply: %v", err)
	}
	pcm, err := rtcwire.DecodePCM(out.Data)
	if err != nil || len(pcm) != 960 {
		t.Fatal("decoded native frame could not be read by original wire")
	}
	var energy float32
	for _, v := range pcm {
		energy += v * v
	}
	if energy < 0.1 {
		t.Fatal("nonempty Opus was lost to silence")
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}
