//go:build linux && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/liveopus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type probeReader struct {
	frames chan sfuroom.ReceivedFrame
	asks   int
}

func (p *probeReader) Live() bool             { return true }
func (p *probeReader) RequestKeyFrame() error { p.asks++; return nil }
func (p *probeReader) ReadFrame(ctx context.Context) (sfuroom.ReceivedFrame, error) {
	select {
	case v := <-p.frames:
		return v, nil
	case <-ctx.Done():
		return sfuroom.ReceivedFrame{}, ctx.Err()
	}
}

func TestPickupProbeRequiresRealNativeAudioAndVideoDecodeForPinnedSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	bind := mediakey.Binding{User: "@matrix:example.invalid", Device: "DEVICE", Member: "accepted", JoinEpoch: 55}
	n, e := liveopus.NewEncoder(24000)
	if e != nil {
		t.Fatal(e)
	}
	defer n.Close()
	b, e := n.Encode(make([]float32, 320))
	if e != nil {
		t.Fatal(e)
	}
	audio := &probeReader{frames: make(chan sfuroom.ReceivedFrame, 2)}
	create := func(bnd mediakey.Binding, source sfuroom.MediaSource, codec mediakey.Codec, p []byte, ts uint32) sfuroom.ReceivedFrame {
		return sfuroom.ReceivedFrame{Source: source, Peer: bnd, Codec: codec, Data: p, RTPTimestamp: ts}
	}
	different := bind
	different.JoinEpoch--
	audio.frames <- create(different, sfuroom.Microphone, mediakey.Opus, b, 0)
	if e = verifyPickupDecode(ctx, audio, bind, sfuroom.Microphone, ""); !errors.Is(e, ErrGoPickupProbe) {
		t.Fatal("valid payload belonging to a replaced member counted as consent evidence")
	}
	audio.frames <- create(bind, sfuroom.Microphone, mediakey.Opus, b, 960)
	if e = verifyPickupDecode(ctx, audio, bind, sfuroom.Microphone, ""); e != nil {
		t.Fatalf("real Opus decode not accepted: %v", e)
	}
	bin, frames := encodedCameraFixture(t)
	camera := &probeReader{frames: make(chan sfuroom.ReceivedFrame, 8)}
	camera.frames <- create(bind, sfuroom.Camera, mediakey.H264, frames[1], 0)
	for i, f := range frames {
		camera.frames <- create(bind, sfuroom.Camera, mediakey.H264, f, uint32((i+1)*3000))
	}
	if e = verifyPickupDecode(ctx, camera, bind, sfuroom.Camera, bin); e != nil || camera.asks != 1 {
		t.Fatalf("current camera failed native decode or missed exact refresh: %v requests=%d", e, camera.asks)
	}
}
