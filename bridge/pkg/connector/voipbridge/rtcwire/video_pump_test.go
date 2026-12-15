package rtcwire

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func waitVideo[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(2 * time.Second):
		t.Fatal("video worker did not advance")
		var zero T
		return zero
	}
}

func TestVideoPumpRetiresFrameWhileProviderOrientationIsBlocked(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan func() bool, 1)
	released := make(chan struct{})
	defer close(released)
	allow := make(chan struct{}, 1)
	oldResult := make(chan bool, 1)
	processed := make(chan string, 4)
	failed := make(chan error, 1)
	p := StartVideoPump(ctx, func(_ context.Context, msg Message) error {
		processed <- msg.Type
		return nil
	}, func(msg Message, gap bool, current func() bool) error {
		if msg.Generation == 1 {
			first <- current
			select {
			case <-released:
			case <-allow:
			}
			oldResult <- current()
		} else {
			processed <- msg.Type
			if !gap || !current() {
				return errors.New("new generation did not recover from previous frame gap")
			}
		}
		return nil
	}, func() error { return nil }, func(err error) { failed <- err })
	p.Frame(Message{Type: "matrix_video", Generation: 1})
	live := waitVideo(t, first)
	if !live() {
		t.Fatal("current frame was not admitted")
	}
	// These calls run while frame orientation is held. No provider operation
	// can keep the gateway reader from admitting mute and replacement.
	p.Frame(Message{Type: "matrix_video", Generation: 1})
	if err := p.Control(Message{Type: "matrix_video_mute"}); err != nil {
		t.Fatal(err)
	}
	if live() {
		t.Fatal("old provider send was still allowed after mute was enqueued")
	}
	if err := p.Control(Message{Type: "matrix_video_start", Generation: 2}); err != nil {
		t.Fatal(err)
	}
	p.Frame(Message{Type: "matrix_video", Generation: 2})
	allow <- struct{}{}
	if waitVideo(t, oldResult) {
		t.Fatal("a frame held by provider work survived the generation change")
	}
	got := []string{waitVideo(t, processed), waitVideo(t, processed), waitVideo(t, processed)}
	if want := []string{"matrix_video_mute", "matrix_video_start", "matrix_video"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("provider order %v, wanted %v", got, want)
	}
	select {
	case err := <-failed:
		t.Fatal(err)
	default:
	}
}

func TestVideoPumpBoundsFrameOverflowAndExpiresStaleFrames(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := make(chan struct{})
	proceed := make(chan struct{}, 1)
	defer close(proceed)
	type observed struct {
		number uint64
		gap    bool
	}
	seen := make(chan observed, 8)
	failed := make(chan error, 1)
	p := StartVideoPump(ctx, func(context.Context, Message) error {
		close(start)
		<-proceed
		return nil
	}, func(msg Message, gap bool, _ func() bool) error {
		seen <- observed{msg.Generation, gap}
		return nil
	}, func() error { return nil }, func(err error) { failed <- err })
	if err := p.Control(Message{Type: "matrix_video_start"}); err != nil {
		t.Fatal(err)
	}
	waitVideo(t, start)
	for n := 1; n <= videoPumpFrames+2; n++ {
		p.Frame(Message{Type: "matrix_video", Generation: uint64(n)})
	}
	p.mu.Lock()
	if len(p.frames) != 2 {
		p.mu.Unlock()
		t.Fatal("overflow did not discard the previous bounded backlog")
	}
	p.frames[0].enqueuedAt = time.Now().Add(-videoPumpMaxFrameAge)
	p.mu.Unlock()
	proceed <- struct{}{}
	if got := waitVideo(t, seen); got != (observed{uint64(videoPumpFrames + 2), true}) {
		t.Fatalf("sent stale media or lost discontinuity: %+v", got)
	}
	select {
	case err := <-failed:
		t.Fatal(err)
	default:
	}
}

func TestVideoPumpControlOverflowInvalidatesInFlightFrame(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inFrame := make(chan func() bool, 1)
	release := make(chan struct{})
	defer close(release)
	applied := make(chan struct{}, 1)
	p := StartVideoPump(ctx, func(context.Context, Message) error {
		applied <- struct{}{}
		return nil
	}, func(_ Message, _ bool, current func() bool) error {
		inFrame <- current
		<-release
		return nil
	}, func() error { return nil }, func(error) {})
	p.Frame(Message{Type: "matrix_video"})
	live := waitVideo(t, inFrame)
	for n := 0; n < videoPumpControls; n++ {
		if err := p.Control(Message{Type: "matrix_video_start"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Control(Message{Type: "matrix_video_mute"}); !errors.Is(err, ErrVideoControlQueueFull) {
		t.Fatalf("overflow: %v", err)
	}
	if live() {
		t.Fatal("overflow did not fail closed")
	}
	cancel()
	select {
	case <-applied:
		t.Fatal("processed a control while frame provider was held")
	default:
	}
}

func TestVideoPumpControlBudgetIncludesQueueTime(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan struct{})
	release := make(chan struct{}, 1)
	controls := make(chan string, 2)
	failed := make(chan error, 1)
	p := StartVideoPump(ctx, func(_ context.Context, msg Message) error {
		controls <- msg.Type
		return nil
	}, func(_ Message, _ bool, _ func() bool) error {
		close(first)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}, func() error { return nil }, func(err error) { failed <- err })
	p.Frame(Message{Type: "matrix_video"})
	waitVideo(t, first)
	if err := p.Control(Message{Type: "matrix_video_start"}); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	p.controls[0].deadline = time.Now().Add(-time.Second)
	p.mu.Unlock()
	// Unblock frame processing without waiting out the production budget.
	release <- struct{}{}
	if err := waitVideo(t, failed); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired control: %v", err)
	}
	select {
	case got := <-controls:
		t.Fatalf("expired provider command was submitted: %s", got)
	default:
	}
}
