package connector

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestOptionalCallNoticeQueueBoundedAcrossReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var queue callNoticeQueue
	started, release := make(chan context.Context, 1), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	if !queue.enqueue(ctx, func(work context.Context) {
		started <- work
		<-release // SDK portal admission may not accept cancellation.
	}) {
		t.Fatal("first job rejected")
	}
	var running context.Context
	select {
	case running = <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("first job did not start")
	}
	retired := make(chan struct{}, callNoticeQueueDepth+1)
	for i := 0; i < callNoticeQueueDepth; i++ {
		if !queue.enqueue(ctx, func(context.Context) { retired <- struct{}{} }) {
			t.Fatalf("notice %d rejected below capacity", i)
		}
	}
	if queue.enqueue(ctx, func(context.Context) { retired <- struct{}{} }) {
		t.Fatal("queue admitted work past its bound")
	}
	queue.pause()
	if queue.enqueue(ctx, func(context.Context) { retired <- struct{}{} }) {
		t.Fatal("disconnected queue accepted work")
	}
	if running.Err() != context.Canceled {
		t.Fatalf("running lookup was not cancelled: %v", running.Err())
	}
	queue.resume()
	ordered := make(chan int, 2)
	for _, i := range []int{1, 2} {
		if !queue.enqueue(ctx, func(context.Context) { ordered <- i }) {
			t.Fatalf("new connection lost notice %d", i)
		}
	}
	select {
	case <-ordered:
		t.Fatal("reconnect started a second in-flight job")
	default:
	}
	releaseOnce.Do(func() { close(release) })
	for _, want := range []int{1, 2} {
		select {
		case <-retired:
			t.Fatal("retired pending notice was dispatched")
		case got := <-ordered:
			if got != want {
				t.Fatalf("notice processed out of order: got %d want %d", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("new connection notices did not make progress")
		}
	}
}
