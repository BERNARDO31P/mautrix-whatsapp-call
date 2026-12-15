package meowcaller

import (
	"context"
	"testing"
	"time"
)

func waitKeyframeTestSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for keyframe worker")
	}
}

func TestMediaKeyframeRequestsCoalesceWhileCallbackBlocked(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	requests := newMediaKeyframeRequests()
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	done := make(chan struct{})
	defer func() {
		if release != nil {
			close(release)
		}
	}()
	go func(unblock <-chan struct{}) {
		defer close(done)
		requests.run(ctx, func() {
			entered <- struct{}{}
			<-unblock
		})
	}(release)
	requests.request(ctx)
	waitKeyframeTestSignal(t, entered)
	// Protocol producers must not block even while the callback is stuck.
	producerDone := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ {
			requests.request(ctx)
		}
		close(producerDone)
	}()
	waitKeyframeTestSignal(t, producerDone)
	if got := len(requests.pending); got != 1 {
		t.Fatalf("pending requests = %d, want 1", got)
	}
	cancel()
	requests.request(ctx)
	// Allow the in-flight callback to finish after cancellation.
	close(release)
	release = nil
	waitKeyframeTestSignal(t, done)
	select {
	case <-entered:
		t.Fatal("queued callback ran after cancellation")
	default:
	}
}

func TestMediaKeyframeRequestsDeliverFollowupAndCancelIdle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	requests := newMediaKeyframeRequests()
	entered := make(chan struct{}, 3)
	done := make(chan struct{})
	// Startup can queue a notification before the worker is started.
	for i := 0; i < 20; i++ {
		requests.request(ctx)
	}
	if got := len(requests.pending); got != 1 {
		t.Fatalf("startup pending requests = %d, want 1", got)
	}
	go func() {
		defer close(done)
		requests.run(ctx, func() { entered <- struct{}{} })
	}()
	waitKeyframeTestSignal(t, entered)
	requests.request(ctx)
	waitKeyframeTestSignal(t, entered)
	cancel()
	waitKeyframeTestSignal(t, done)
	requests.request(ctx)
	if got := len(requests.pending); got != 0 {
		t.Fatalf("request accepted after cancellation: %d", got)
	}
}
