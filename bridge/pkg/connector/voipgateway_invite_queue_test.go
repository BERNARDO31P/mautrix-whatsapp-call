package connector

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestRTCProviderInviteQueueFencesExpiryAndPreservesOrder(t *testing.T) {
	queue := make(chan rtcProviderInvite, rtcProviderInviteQueueDepth)
	queue <- rtcProviderInvite{targets: []string{"expired"}, deadline: time.Now().Add(-time.Second)}
	targets := []string{"first"}
	if err := enqueueRTCProviderInvite(context.Background(), queue, targets); err != nil {
		t.Fatal(err)
	}
	targets[0] = "mutated"
	if err := enqueueRTCProviderInvite(context.Background(), queue, []string{"second"}); err != nil {
		t.Fatal(err)
	}
	close(queue)
	var applied []string
	var failures []error
	runRTCProviderInvites(context.Background(), queue, func(ctx context.Context, targets []string) error {
		if _, finite := ctx.Deadline(); !finite {
			t.Error("provider submission is missing its deadline")
		}
		applied = append(applied, targets[0])
		return nil
	}, func(err error) { failures = append(failures, err) })
	if len(applied) != 2 || applied[0] != "first" || applied[1] != "second" {
		t.Fatal("queue lost ownership or changed ordering:", applied)
	}
	if len(failures) != 1 || !errors.Is(failures[0], context.DeadlineExceeded) {
		t.Fatal("expired work was not reported separately:", failures)
	}
}

func TestRTCProviderInviteQueueDoesNotBlockOrStartWorkAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue := make(chan rtcProviderInvite, 1)
	started, done := make(chan struct{}), make(chan struct{})
	var calls int
	var once sync.Once
	go func() {
		defer close(done)
		runRTCProviderInvites(ctx, queue, func(attempt context.Context, _ []string) error {
			calls++
			once.Do(func() { close(started) })
			<-attempt.Done()
			return attempt.Err()
		}, func(error) {})
	}()
	if err := enqueueRTCProviderInvite(ctx, queue, []string{"first"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("provider worker did not start")
	}
	if err := enqueueRTCProviderInvite(ctx, queue, []string{"second"}); err != nil {
		t.Fatal(err)
	}
	if err := enqueueRTCProviderInvite(ctx, queue, []string{"third"}); !errors.Is(err, errRTCProviderInviteQueueFull) {
		t.Fatalf("overflow blocked or was not rejected: %v", err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("provider worker did not observe gateway cancellation")
	}
	if calls != 1 {
		t.Fatalf("queued provider work started after gateway cancellation: %d", calls)
	}
}
