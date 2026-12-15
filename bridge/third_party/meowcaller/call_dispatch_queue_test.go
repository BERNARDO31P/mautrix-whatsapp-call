package meowcaller

import (
	"context"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
)

func waitDispatch[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("dispatch timeout")
		var zero T
		return zero
	}
}

func TestCallDispatchFIFOAndBound(t *testing.T) {
	var q callDispatchQueue
	started, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	result := make(chan int, callDispatchQueueLimit)
	ctx := context.Background()
	if !q.submit(ctx, func() { close(started); <-release }) {
		t.Fatal("initial job rejected")
	}
	waitDispatch(t, started)
	for i := 0; i < callDispatchQueueLimit; i++ {
		n := i
		if !q.submit(ctx, func() { result <- n }) {
			t.Fatalf("job %d rejected", i)
		}
	}
	if q.submit(ctx, func() {}) {
		t.Fatal("queue exceeded bound")
	}
	close(release)
	for i := 0; i < callDispatchQueueLimit; i++ {
		if got := waitDispatch(t, result); got != i {
			t.Fatalf("order %d != %d", got, i)
		}
	}
}

func TestCallDispatchDiscardAndCancellation(t *testing.T) {
	var q callDispatchQueue
	started, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	result := make(chan int, 3)
	ctx := context.Background()
	if !q.submit(ctx, func() { close(started); <-release }) {
		t.Fatal("initial job rejected")
	}
	waitDispatch(t, started)
	if !q.submit(ctx, func() { result <- 1 }) {
		t.Fatal("discard candidate rejected")
	}
	q.discardPending()
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if !q.submit(cancelCtx, func() { result <- 2 }) {
		t.Fatal("cancellation candidate rejected")
	}
	cancel()
	if q.submit(cancelCtx, func() {}) {
		t.Fatal("cancelled job admitted")
	}
	if !q.submit(ctx, func() { result <- 3 }) {
		t.Fatal("replacement job rejected")
	}
	close(release)
	if got := waitDispatch(t, result); got != 3 {
		t.Fatalf("discarded job executed: %d", got)
	}
	select {
	case got := <-result:
		t.Fatalf("unexpected job %d", got)
	default:
	}
}

func TestTerminalDispatchReservePreservesFIFOAndHardLimit(t *testing.T) {
	var q callDispatchQueue
	started, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	ctx := context.Background()
	limit := callDispatchQueueLimit + callDispatchTerminalReserve
	dispatched := make(chan int, limit)
	if !q.submit(ctx, func() { close(started); <-release }) {
		t.Fatal("initial job not scheduled")
	}
	waitDispatch(t, started)
	for i := 0; i < limit; i++ {
		if !q.submitKind(ctx, i >= callDispatchQueueLimit, func() { dispatched <- i }) {
			t.Fatalf("job %d rejected below bound", i)
		}
	}
	if q.submit(ctx, func() {}) || q.submitKind(ctx, true, func() {}) {
		t.Fatal("hard queue bound exceeded")
	}
	close(release)
	for i := 0; i < limit; i++ {
		if got := waitDispatch(t, dispatched); got != i {
			t.Fatalf("terminal reserve reordered jobs: got %d want %d", got, i)
		}
	}
}

func TestTerminalDispatchReserveClassifiesOnlyExactControlShape(t *testing.T) {
	for _, tt := range []struct {
		wrapper, action, id string
		want                bool
	}{
		{"call", "terminate", "fixture", true},
		{"call", "reject", "fixture", true},
		{"call", "terminate", "", false},
		{"ack", "terminate", "fixture", false},
		{"call", "offer", "fixture", false},
		{"call", "accept", "fixture", false},
	} {
		node := &waBinary.Node{Tag: tt.wrapper, Content: []waBinary.Node{{Tag: tt.action, Attrs: waBinary.Attrs{"call-id": tt.id}}}}
		if got := rawCallUsesTerminalReserve(node); got != tt.want {
			t.Errorf("%s/%s reserve = %t want %t", tt.wrapper, tt.action, got, tt.want)
		}
	}
}
