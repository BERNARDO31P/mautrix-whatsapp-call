package meowcaller

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func awaitPlayoutTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for playout ownership")
		var zero T
		return zero
	}
}

func TestAudioPlayoutTransitionPreservesPendingDirectFrames(t *testing.T) {
	h := newAudioPlayoutTransition(1)
	sink := &playoutTestSink{}
	for i := 0; i < 2; i++ {
		if mixed, started, err := h.pushDirect(uint32(i*FrameSamples), constantPCM(FrameSamples, float32(i+1)), sink); mixed || started || err != nil {
			t.Fatalf("direct prefill: %v %v %v", mixed, started, err)
		}
	}
	h.requestMixing()
	h.requestMixing()
	if mixed, _, err := h.pushDirect(2*FrameSamples, constantPCM(FrameSamples, 3), sink); !mixed || err != nil {
		t.Fatal("new frame was not routed to mixer")
	}
	p := h.takeForMixing(context.Background())
	if p == nil || h.takeForFlush() != nil || h.takeForMixing(context.Background()) != nil {
		t.Fatal("direct buffer ownership was not transferred exactly once")
	}
	if err := p.Drain(sink); err != nil {
		t.Fatal(err)
	}
	if len(sink.frames) != 2 || sink.frames[0][0] != 1 || sink.frames[1][0] != 2 {
		t.Fatal("direct prefill or pending frame lost or reordered")
	}
}

func TestAudioPlayoutTransitionRequestDoesNotWaitForSink(t *testing.T) {
	h := newAudioPlayoutTransition(1)
	entered, release := make(chan struct{}), make(chan struct{})
	releaseSink := sync.OnceFunc(func() { close(release) })
	defer releaseSink()
	var frames [][]float32
	sink := SinkFunc(func(frame []float32) {
		if len(frames) == 0 {
			close(entered)
			<-release
		}
		frames = append(frames, frame)
	})
	for i := 0; i < 2; i++ {
		h.pushDirect(uint32(i*FrameSamples), constantPCM(FrameSamples, float32(i+1)), sink)
	}
	pushed := make(chan struct{})
	go func() {
		h.pushDirect(2*FrameSamples, constantPCM(FrameSamples, 3), sink)
		close(pushed)
	}()
	awaitPlayoutTest(t, entered)
	requested := make(chan struct{})
	go func() {
		h.requestMixing()
		close(requested)
	}()
	awaitPlayoutTest(t, requested)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	taken := make(chan *audioPlayoutBuffer, 1)
	go func() { taken <- h.takeForMixing(ctx) }()
	cancel()
	if p := awaitPlayoutTest(t, taken); p != nil {
		t.Fatal("cancelled mixing worker obtained active direct buffer")
	}
	// The direct callback is still blocked. No shutdown wait is imposed on
	// the mixing worker or the request producer.
	select {
	case <-pushed:
		t.Fatal("direct write completed before sink release")
	default:
	}
	releaseSink()
	awaitPlayoutTest(t, pushed)
	if p := h.takeForFlush(); p == nil {
		t.Fatal("cancelled transition lost direct buffer ownership")
	}
}

func TestAudioPlayoutTransitionWaitsForDirectWriteBeforeDrain(t *testing.T) {
	h := newAudioPlayoutTransition(1)
	entered, release := make(chan struct{}), make(chan struct{})
	releaseSink := sync.OnceFunc(func() { close(release) })
	defer releaseSink()
	var frames [][]float32
	sink := SinkFunc(func(frame []float32) {
		if len(frames) == 0 {
			close(entered)
			<-release
		}
		frames = append(frames, frame)
	})
	for i := 0; i < 2; i++ {
		h.pushDirect(uint32(i*FrameSamples), constantPCM(FrameSamples, float32(i+1)), sink)
	}
	pushed := make(chan struct{})
	go func() {
		h.pushDirect(2*FrameSamples, constantPCM(FrameSamples, 3), sink)
		close(pushed)
	}()
	awaitPlayoutTest(t, entered)
	h.requestMixing()
	taken := make(chan *audioPlayoutBuffer, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { taken <- h.takeForMixing(ctx) }()
	select {
	case <-taken:
		releaseSink()
		t.Fatal("mixing worker acquired buffer during direct write")
	case <-time.After(10 * time.Millisecond):
	}
	releaseSink()
	awaitPlayoutTest(t, pushed)
	p := awaitPlayoutTest(t, taken)
	if p == nil {
		t.Fatal("direct buffer not transferred")
	}
	if err := p.Drain(sink); err != nil {
		t.Fatal(err)
	}
	if len(frames) != 3 || frames[0][0] != 1 || frames[1][0] != 2 || frames[2][0] != 3 {
		t.Fatal("direct writes and drain did not preserve order")
	}
}

func TestAudioPlayoutTransitionCancelledBeforeTransferCanFlush(t *testing.T) {
	h := newAudioPlayoutTransition(1)
	sink := &playoutTestSink{}
	for i := 0; i < 3; i++ {
		h.pushDirect(uint32(i*FrameSamples), constantPCM(FrameSamples, float32(i+1)), sink)
	}
	h.requestMixing()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if p := h.takeForMixing(ctx); p != nil {
		t.Fatal("cancelled worker took direct buffer")
	}
	p := h.takeForFlush()
	if p == nil || h.takeForFlush() != nil {
		t.Fatal("direct flush did not obtain sole ownership")
	}
	if err := p.Flush(sink); err != nil {
		t.Fatal(err)
	}
	if len(sink.frames) != 3 || sink.frames[2][0] != 3 {
		t.Fatal("normal direct flush lost pending frame")
	}
}

func TestAudioPlayoutTransitionDrainStopsAfterCancellation(t *testing.T) {
	h := newAudioPlayoutTransition(1)
	for i := 0; i < 2; i++ {
		h.pushDirect(uint32(i*FrameSamples), constantPCM(FrameSamples, float32(i+1)), nil)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.requestMixing()
	p := h.takeForMixing(ctx)
	writes := 0
	sink := SinkFunc(func(frame []float32) {
		writes++
		cancel()
	})
	if err := drainAudioPlayoutForMixing(ctx, p, sink); !errors.Is(err, context.Canceled) {
		t.Fatalf("drain returned %v, want cancellation", err)
	}
	if writes != 1 {
		t.Fatalf("drain wrote %d frames after cancellation, want one total", writes)
	}
	if h.takeForFlush() != nil {
		t.Fatal("cancelled drain made transferred buffer available for replay")
	}
}

type guardedPlayoutTestSink struct {
	playoutTestSink
	guards []func() bool
}

func (s *guardedPlayoutTestSink) WriteGroupPCM(frame []float32, current func() bool) error {
	s.guards = append(s.guards, current)
	return nil
}

func TestSingleSourceGroupDrainKeepsGuardForTransportQueue(t *testing.T) {
	p := newAudioPlayoutBuffer()
	sink := &guardedPlayoutTestSink{}
	scope := groupAudioScope{rosterGeneration: 1}
	valid := true
	for i := range 2 {
		if _, err := p.PushScoped(scope, func() bool { return valid }, uint32(i*FrameSamples), constantPCM(FrameSamples, 0.5), nil); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := drainAudioPlayoutForMixing(ctx, p, sink); err != nil {
		t.Fatal(err)
	}
	if len(sink.guards) != 2 || len(sink.frames) != 0 || !sink.guards[0]() {
		t.Fatal("handoff discarded the provider scope")
	}
	valid = false
	if sink.guards[0]() || sink.guards[1]() {
		t.Fatal("handoff conditioned queued PCM on context alone")
	}
}
