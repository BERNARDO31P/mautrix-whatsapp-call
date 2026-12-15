//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/liveopus"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type humanUplinkFixture struct {
	read    func(context.Context) (sfuroom.ReceivedFrame, error)
	current func() bool
	closed  atomic.Bool
}

func (f *humanUplinkFixture) Close() error { f.closed.Store(true); return nil }
func (f *humanUplinkFixture) Live() bool   { return !f.closed.Load() && f.current() }
func (f *humanUplinkFixture) ReadFrame(ctx context.Context) (sfuroom.ReceivedFrame, error) {
	return f.read(ctx)
}

func TestHumanMicrophoneMuteFencesReadAndNewTrackRestartsNativePCM(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	_ = right.SetDeadline(time.Now().Add(3 * time.Second))
	peer := mediakey.Binding{Room: "!call:test", Slot: "m.call#room", User: "@human:test", Device: "known", Member: "original"}
	var state atomic.Int32
	readOld := make(chan struct{})
	releaseOld := make(chan struct{})
	var original atomic.Pointer[humanUplinkFixture]
	enc, e := liveopus.NewEncoder(32000)
	if e != nil {
		t.Fatal(e)
	}
	defer enc.Close()
	opus, e := enc.Encode(make([]float32, 960))
	if e != nil {
		t.Fatal(e)
	}
	source := func(n uint32) sfuroom.ReceivedFrame {
		return sfuroom.ReceivedFrame{Peer: peer, Source: sfuroom.Microphone, Codec: mediakey.Opus, RTPTimestamp: n * 2880, Data: append([]byte(nil), opus...)}
	}
	h := GoHumanMicrophone{call: "call", bitrate: 32000, peer: peer, current: func() bool { return true },
		manifest: func() (sfuroom.PeerManifest, error) {
			m := sfuroom.PeerManifest{Peer: peer, Flow: focus.MSC4195, ParticipantSID: "human"}
			switch state.Load() {
			case 0:
				m.Tracks = []sfuroom.AdvertisedTrack{{Source: sfuroom.Microphone, SID: "original"}}
			case 1:
				m.Tracks = []sfuroom.AdvertisedTrack{{Source: sfuroom.Microphone, SID: "original", Muted: true}}
			case 2:
				m.Tracks = []sfuroom.AdvertisedTrack{{Source: sfuroom.Microphone, SID: "replacement"}}
			}
			return m, nil
		},
		subscribe: func(_ context.Context, _ sfuroom.PeerManifest, picked sfuroom.AdvertisedTrack, current func() bool) (humanMicSubscription, error) {
			f := &humanUplinkFixture{current: current}
			if picked.SID == "original" {
				original.Store(f)
				f.read = func(ctx context.Context) (sfuroom.ReceivedFrame, error) {
					close(readOld)
					select {
					case <-releaseOld:
						return source(1), nil
					case <-ctx.Done():
						return sfuroom.ReceivedFrame{}, ctx.Err()
					}
				}
			} else {
				ticks := uint32(0)
				f.read = func(ctx context.Context) (sfuroom.ReceivedFrame, error) {
					if ticks < 3 {
						ticks++
						return source(ticks), nil
					}
					<-ctx.Done()
					return sfuroom.ReceivedFrame{}, ctx.Err()
				}
			}
			return f, nil
		},
	}
	done := make(chan error, 1)
	go func() { done <- h.Forward(ctx, rtcwire.NewPeer(left, left), func() bool { return true }) }()
	read := func(typ string) rtcwire.Message {
		t.Helper()
		m, e := rtcwire.Read(right)
		if e != nil || m.Type != typ || m.CallID != "call" {
			t.Fatalf("got %q instead of %q: %v", m.Type, typ, e)
		}
		return m
	}
	read("matrix_audio_unmute")
	select {
	case <-readOld:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	state.Store(1)
	if original.Load().Live() {
		t.Fatal("muted track retained live guard")
	}
	close(releaseOld)
	read("matrix_audio_mute")
	state.Store(2)
	read("matrix_audio_unmute")
	m := read("matrix_audio")
	if len(m.Data) != rtcwire.AudioBytes || !original.Load().closed.Load() {
		t.Fatal("replacement did not deliver native PCM with old track closed")
	}
	cancel()
	<-done
}
