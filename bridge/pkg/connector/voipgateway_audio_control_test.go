package connector

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestRTCAudioControlSupersededUnmuteCannotOpenPCM(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var gate atomic.Bool
	signals := make(chan bool)
	release := make(chan struct{})
	control := startRTCProviderAudioControl(ctx, gate.Store, func(attempt context.Context, muted bool) error {
		select {
		case signals <- muted:
		case <-attempt.Done():
			return attempt.Err()
		}
		if !muted {
			select {
			case <-release:
			case <-attempt.Done():
				return attempt.Err()
			}
		}
		return nil
	}, func(err error) { t.Error("unexpected signal failure:", err) })
	awaitSignal := func(want bool) {
		t.Helper()
		select {
		case got := <-signals:
			if got != want {
				t.Fatalf("signalled mute = %v, want %v", got, want)
			}
		case <-time.After(time.Second):
			t.Fatal("no provider control")
		}
	}
	if err := control.enqueue(true); err != nil || !gate.Load() {
		t.Fatalf("mute did not close PCM synchronously: %v", err)
	}
	awaitSignal(true)
	if err := control.enqueue(false); err != nil {
		t.Fatal(err)
	}
	awaitSignal(false)
	if err := control.enqueue(true); err != nil || !gate.Load() {
		t.Fatalf("new mute did not close PCM while the old unmute was in flight: %v", err)
	}
	close(release)
	awaitSignal(true)
	if !gate.Load() {
		t.Fatal("obsolete unmute reopened PCM")
	}
	if err := control.enqueue(false); err != nil {
		t.Fatal(err)
	}
	awaitSignal(false)
	deadline := time.Now().Add(time.Second)
	for gate.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if gate.Load() {
		t.Fatal("current acknowledged unmute did not reopen PCM")
	}
}

func TestRTCAudioControlFailedUnmuteRemainsMuted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var gate atomic.Bool
	gate.Store(true)
	failed := make(chan error, 1)
	expected := errors.New("provider result unconfirmed")
	control := startRTCProviderAudioControl(ctx, gate.Store, func(context.Context, bool) error {
		return expected
	}, func(err error) { failed <- err })
	if err := control.enqueue(false); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-failed:
		if !errors.Is(err, expected) || !gate.Load() {
			t.Fatalf("unconfirmed unmute was not fenced: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("signal failure was not reported")
	}
}

func TestRTCAudioControlCanReplayBoundedPickupBacklog(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var gate atomic.Bool
	signalStarted := make(chan struct{}, 1)
	control := startRTCProviderAudioControl(ctx, gate.Store, func(attempt context.Context, muted bool) error {
		signalStarted <- struct{}{}
		<-attempt.Done()
		return attempt.Err()
	}, func(err error) { t.Error("unexpected failure:", err) })
	// Use the exact admitted pickup batch size, rather than relying on the
	// asynchronous provider worker to drain controls as they are handed off.
	for i := 0; i < rtcwire.MaxPickupControls; i++ {
		if err := control.enqueue(i%2 == 0); err != nil {
			t.Fatalf("admitted pickup control %d could not be replayed: %v", i+1, err)
		}
	}
	select {
	case <-signalStarted:
	case <-time.After(time.Second):
		t.Fatal("provider control worker did not start")
	}
	if !gate.Load() {
		t.Fatal("unconfirmed unmute reopened the PCM gate")
	}
	if err := control.enqueue(false); err != nil {
		t.Fatalf("queue did not account for its in-flight item: %v", err)
	}
	if err := control.enqueue(false); !errors.Is(err, errRTCAudioControlQueueFull) || !gate.Load() {
		t.Fatalf("queue overflow must fail closed: %v", err)
	}
}
