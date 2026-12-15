package meowcaller

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

func TestMediaTaskFailureWakesReceiver(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	failure := errors.New("relay write failed")
	go failMediaTask(cancel, "audio RTP sender", failure)
	select {
	case <-ctx.Done():
		if !errors.Is(context.Cause(ctx), failure) {
			t.Fatal(context.Cause(ctx))
		}
	case <-time.After(time.Second):
		t.Fatal("receiver not notified")
	}
}

func TestMediaTaskFailurePreservesParentCancellation(t *testing.T) {
	parent, stop := context.WithCancel(context.Background())
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	stop()
	failMediaTask(cancel, "relay", errors.New("socket closed"))
	if !errors.Is(context.Cause(ctx), context.Canceled) {
		t.Fatal(context.Cause(ctx))
	}
}

func TestMediaTaskFailureConcurrentFirstCause(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	a, b := errors.New("a"), errors.New("b")
	var wg sync.WaitGroup
	for _, err := range []error{a, b} {
		wg.Add(1)
		go func(err error) { defer wg.Done(); failMediaTask(cancel, "relay", err) }(err)
	}
	wg.Wait()
	cause := context.Cause(ctx)
	if !errors.Is(cause, a) && !errors.Is(cause, b) {
		t.Fatal(cause)
	}
	failMediaTask(cancel, "late", errors.New("late"))
	if context.Cause(ctx) != cause {
		t.Fatal("first cause replaced")
	}
}

func TestMediaTaskPacketFailure(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	failure := errors.New("write failed")
	n, err := sendMediaTaskPacket(ctx, cancel, "video", func([]byte) (int, error) { return 1, failure }, []byte{1, 2})
	if n != 1 || !errors.Is(err, failure) || !errors.Is(context.Cause(ctx), failure) {
		t.Fatal(n, err, context.Cause(ctx))
	}
	_, err = sendMediaTaskPacket(ctx, cancel, "app-data", func([]byte) (int, error) { t.Fatal("write after cancellation"); return 0, nil }, []byte{1})
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	shortCtx, shortCancel := context.WithCancelCause(context.Background())
	defer shortCancel(nil)
	n, err = sendMediaTaskPacket(shortCtx, shortCancel, "video", func([]byte) (int, error) { return 1, nil }, []byte{1, 2})
	if n != 1 || !errors.Is(err, io.ErrShortWrite) || !errors.Is(context.Cause(shortCtx), io.ErrShortWrite) {
		t.Fatal(n, err, context.Cause(shortCtx))
	}
}

func TestMediaTaskPacketSuccess(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	n, err := sendMediaTaskPacket(ctx, cancel, "app-data", func(p []byte) (int, error) { return len(p), nil }, []byte{1, 2})
	if n != 2 || err != nil || ctx.Err() != nil {
		t.Fatal(n, err, ctx.Err())
	}
}

func TestAudioEncodeFailuresBoundConsecutiveMlowErrors(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	var failures audioEncodeFailures
	err := errors.New("encoder failure")
	for i := 0; i < maxConsecutiveMlowEncodeFailures-1; i++ {
		if failures.observe(cancel, "MLow encoder", maxConsecutiveMlowEncodeFailures, err) || ctx.Err() != nil {
			t.Fatal("transient failure terminated media")
		}
	}
	if failures.observe(cancel, "MLow encoder", maxConsecutiveMlowEncodeFailures, nil) || failures.consecutive != 0 {
		t.Fatal("successful frame did not reset failure budget")
	}
	for i := 0; i < maxConsecutiveMlowEncodeFailures-1; i++ {
		if failures.observe(cancel, "MLow encoder", maxConsecutiveMlowEncodeFailures, err) || ctx.Err() != nil {
			t.Fatal("reset budget was not respected")
		}
	}
	if !failures.observe(cancel, "MLow encoder", maxConsecutiveMlowEncodeFailures, err) || !errors.Is(context.Cause(ctx), err) {
		t.Fatal("persistent encoder failure was not propagated", context.Cause(ctx))
	}
}

func TestAudioEncodeFailuresOpusRemainsFatal(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	var failures audioEncodeFailures
	err := errors.New("opus encoder failure")
	if !failures.observe(cancel, "Opus encoder", 1, err) || !errors.Is(context.Cause(ctx), err) {
		t.Fatal("Opus encoder failure was not propagated", context.Cause(ctx))
	}
}

func TestGenerationBoundMediaPacketsDoNotCrossRelayReplacement(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	old, next := newFakeRelayChannel(), newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{})
	defer link.Close()
	generation := link.generation()
	if _, err := sendMediaTaskPacketForGeneration(ctx, cancel, "video", link, generation, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := link.swap(next, &relayEndpoint{}); err != nil {
		t.Fatal(err)
	}
	if n, err := sendMediaTaskPacketForGeneration(ctx, cancel, "video", link, generation, []byte{2}); n != 0 || err != errRelayGenerationChanged || ctx.Err() != nil {
		t.Fatalf("superseded fragment: %d %v %v", n, err, ctx.Err())
	}
	if old.sentCount() != 1 || next.sentCount() != 0 {
		t.Fatal("fragment crossed relay replacement")
	}
	if _, err := sendMediaTaskPacketForGeneration(ctx, cancel, "video", link, link.generation(), []byte{3}); err != nil || next.sentCount() != 1 {
		t.Fatal("new generation failed", err)
	}
}

func TestGenerationBoundMediaPacketKeepsAttemptedWriteFailureFatal(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	old := &blockedPartialRelay{fakeRelayChannel: newFakeRelayChannel(), entered: make(chan struct{})}
	next := newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{})
	defer link.Close()
	result := make(chan error, 1)
	go func() {
		_, err := sendMediaTaskPacketForGeneration(ctx, cancel, "video", link, 0, []byte{1, 2})
		result <- err
	}()
	select {
	case <-old.entered:
	case <-time.After(time.Second):
		t.Fatal("write did not start")
	}
	if err := link.swap(next, &relayEndpoint{}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil || err == errRelayGenerationChanged || !errors.Is(context.Cause(ctx), err) || next.sentCount() != 0 {
			t.Fatal("attempted write lost its fatal result", err, context.Cause(ctx))
		}
	case <-time.After(time.Second):
		t.Fatal("retirement did not release the write")
	}
}

func TestMediaTaskPacketStopsSubsequentPeriodicWrites(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	cause := errors.New("media session stopped between periodic writes")
	writes := 0
	send := func(p []byte) (int, error) {
		writes++
		cancel(cause)
		return len(p), nil
	}
	if n, err := sendMediaTaskPacket(ctx, cancel, "allocation", send, []byte{1}); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	for _, task := range []string{"consent", "audio report", "video report"} {
		if n, err := sendMediaTaskPacket(ctx, cancel, task, send, []byte{2}); n != 0 || !errors.Is(err, cause) {
			t.Fatal(task, n, err)
		}
	}
	if writes != 1 || context.Cause(ctx) != cause {
		t.Fatal(writes, context.Cause(ctx))
	}
}
