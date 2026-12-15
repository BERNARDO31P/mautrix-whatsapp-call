package rtcwire

import (
	"context"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"
)

func TestAwaitPickupDrainsMediaAndPreservesControlOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	frames := make(chan Message)
	accepted := make(chan struct{})
	type result struct {
		pending PickupBuffer
		err     error
	}
	finished := make(chan result, 1)
	go func() {
		pending, err := AwaitPickup(ctx, "call", frames, false, func(ctx context.Context) error {
			select {
			case <-accepted:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		finished <- result{pending, err}
	}()
	send := func(kind string) {
		t.Helper()
		select {
		case frames <- Message{Type: kind, CallID: "call"}:
		case <-ctx.Done():
			t.Fatal("pickup stopped draining", ctx.Err())
		}
	}
	controls := []string{"matrix_audio_mute", "matrix_video_start", "matrix_video_stop", "matrix_audio_unmute"}
	for _, ctrl := range controls {
		send(ctrl)
		for i := 0; i < 100; i++ {
			send("matrix_audio")
			send("matrix_video")
		}
	}
	close(accepted)
	select {
	case got := <-finished:
		if got.err != nil || !got.pending.DroppedVideo {
			t.Fatalf("pickup: %+v", got)
		}
		var kinds []string
		for _, msg := range got.pending.Controls {
			kinds = append(kinds, msg.Type)
		}
		if !reflect.DeepEqual(kinds, controls) {
			t.Fatalf("controls: %v", kinds)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestAwaitPickupCancelsProviderOnTerminalOrInvalidInput(t *testing.T) {
	cases := []struct {
		name       string
		frames     []Message
		closeInput bool
	}{
		{name: "hangup", frames: []Message{{Type: "hangup", CallID: "call"}}},
		{name: "reject", frames: []Message{{Type: "reject", CallID: "call"}}},
		{name: "worker-error", frames: []Message{{Type: "error", CallID: "call", Reason: "failure"}}},
		{name: "mismatch", frames: []Message{{Type: "matrix_audio", CallID: "different"}}},
		{name: "duplicate-answer", frames: []Message{{Type: "answer", CallID: "call"}}},
		{name: "closed", closeInput: true},
		{name: "overflow", frames: make([]Message, MaxPickupControls+1)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			frames := make(chan Message, len(c.frames))
			started := make(chan struct{})
			ended := make(chan struct{})
			type pickupResult struct {
				pending PickupBuffer
				err     error
			}
			result := make(chan pickupResult, 1)
			go func() {
				pending, err := AwaitPickup(ctx, "call", frames, false, func(ctx context.Context) error {
					close(started)
					defer close(ended)
					<-ctx.Done()
					return ctx.Err()
				})
				result <- pickupResult{pending, err}
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("provider did not start")
			}
			for _, msg := range c.frames {
				if msg.Type == "" {
					msg = Message{Type: "matrix_audio_mute", CallID: "call"}
				}
				frames <- msg
			}
			if c.closeInput {
				close(frames)
			}
			var pending PickupBuffer
			var err error
			select {
			case got := <-result:
				pending, err = got.pending, got.err
			case <-ctx.Done():
				t.Fatal("pickup did not return")
			}
			if err == nil || len(pending.Controls) != 0 {
				t.Fatalf("unexpected success: %+v %v", pending, err)
			}
			if c.closeInput && !errors.Is(err, io.EOF) {
				t.Fatalf("wanted EOF: %v", err)
			}
			select {
			case <-ended:
			case <-ctx.Done():
				t.Fatal("provider not canceled")
			}
		})
	}
}

func TestAwaitPickupDeadlineDoesNotWaitForProviderReturn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	_, err := AwaitPickup(ctx, "call", nil, false, func(context.Context) error { <-release; return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wanted deadline: %v", err)
	}
}

func TestAwaitPickupProviderFailureAndPrecancel(t *testing.T) {
	failure := errors.New("provider refused")
	if _, err := AwaitPickup(context.Background(), "call", nil, false, func(context.Context) error { return failure }); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := AwaitPickup(ctx, "call", nil, false, func(context.Context) error { panic("must not start") }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestStreamFramesPreservesTerminalBeforeEOF(t *testing.T) {
	for _, kind := range []string{"reject", "error", "hangup"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			n := 0
			finished := make(chan struct{})
			frames := StreamFrames(ctx, func() (Message, error) {
				n++
				if n == 1 {
					return Message{Type: kind, CallID: "call"}, nil
				}
				close(finished)
				return Message{}, io.EOF
			})
			select {
			case <-finished:
			case <-ctx.Done():
				t.Fatal("reader did not reach EOF")
			}
			msg, ok := <-frames
			if !ok || msg.Type != kind || ctx.Err() != nil {
				t.Fatalf("terminal frame lost: %#v %v %v", msg, ok, ctx.Err())
			}
			if _, ok := <-frames; ok {
				t.Fatal("stream did not close after terminal frame")
			}
		})
	}
}

func TestStreamFramesCancellationUnblocksFullQueue(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	second := make(chan struct{})
	n := 0
	frames := StreamFrames(ctx, func() (Message, error) {
		n++
		if n == 2 {
			close(second)
		}
		return Message{Type: "answer", CallID: "call"}, nil
	})
	select {
	case <-second:
	case <-time.After(time.Second):
		t.Fatal("reader never filled queue")
	}
	cancel()
	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-frames:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("reader remained blocked after cancellation")
		}
	}
}

func TestPickupSuccessDoesNotOvertakeQueuedTerminal(t *testing.T) {
	for _, terminal := range []string{"hangup", "reject", "error", "closed"} {
		t.Run(terminal, func(t *testing.T) {
			for i := 0; i < 64; i++ {
				frames := make(chan Message, 4)
				frames <- Message{Type: "matrix_audio_unmute", CallID: "call"}
				frames <- Message{Type: "matrix_video", CallID: "call"}
				if terminal == "closed" {
					close(frames)
				} else {
					frames <- Message{Type: terminal, CallID: "call"}
				}
				done := make(chan error, 1)
				done <- nil
				pending, err := new(PickupBuffer).awaitResult(context.Background(), "call", frames, done)
				if err == nil || len(pending.Controls) != 0 {
					t.Fatalf("provider success escaped queued %s: %+v, %v", terminal, pending, err)
				}
				if terminal == "closed" && !errors.Is(err, io.EOF) {
					t.Fatalf("wanted EOF: %v", err)
				}
			}
		})
	}
}

func TestAwaitPickupDoesNotStartProviderAfterAlreadyQueuedTerminal(t *testing.T) {
	for _, event := range []string{"hangup", "reject", "error", "closed"} {
		t.Run(event, func(t *testing.T) {
			frames := make(chan Message, 2)
			frames <- Message{Type: "matrix_audio_unmute", CallID: "call"}
			if event == "closed" {
				close(frames)
			} else {
				frames <- Message{Type: event, CallID: "call"}
			}
			started := make(chan struct{})
			pending, err := AwaitPickup(context.Background(), "call", frames, false, func(context.Context) error {
				close(started)
				return nil
			})
			if err == nil || len(pending.Controls) != 0 {
				t.Fatalf("queued terminal was accepted: %+v %v", pending, err)
			}
			if errors.Is(err, ErrPickupRejected) != (event == "reject") {
				t.Fatalf("decline classification changed for %s: %v", event, err)
			}
			select {
			case <-started:
				t.Fatal("submitted provider answer after already queued terminal")
			case <-time.After(20 * time.Millisecond):
			}
		})
	}
}

func TestAwaitPickupDefersGroupRequestUntilProviderSettles(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	frames := make(chan Message)
	started := make(chan struct{})
	release := make(chan struct{})
	type outcome struct {
		buffer PickupBuffer
		err    error
	}
	finished := make(chan outcome, 1)
	go func() {
		buffer, err := AwaitPickup(ctx, "call", frames, true, func(ctx context.Context) error {
			close(started)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			}
		})
		finished <- outcome{buffer, err}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("provider not started")
	}
	request := Message{Type: "matrix_participant_request", CallID: "call", Group: true}
	send := func(msg Message) {
		t.Helper()
		select {
		case frames <- msg:
		case out := <-finished:
			t.Fatalf("pickup ended before provider settlement: %v", out.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	send(request)
	send(Message{Type: "matrix_audio_mute", CallID: "call"})
	close(release)
	select {
	case out := <-finished:
		if out.err != nil || out.buffer.ParticipantRequest == nil || !IsParticipantRequest(*out.buffer.ParticipantRequest, "call") || len(out.buffer.Controls) != 1 {
			t.Fatalf("pickup did not return admitted controls: %+v", out)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestAwaitPickupDoesNotReplayInvalidOrRetiredParticipantRequest(t *testing.T) {
	request := Message{Type: "matrix_participant_request", CallID: "call", Group: true}
	for _, tc := range []struct {
		name   string
		group  bool
		frames []Message
	}{
		{"direct", false, []Message{request}},
		{"duplicate", true, []Message{request, request}},
		{"bad group claim", true, []Message{{Type: request.Type, CallID: request.CallID}}},
		{"terminal", true, []Message{request, {Type: "reject", CallID: "call"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frames := make(chan Message, len(tc.frames))
			for _, msg := range tc.frames {
				frames <- msg
			}
			out, err := AwaitPickup(context.Background(), "call", frames, tc.group, func(context.Context) error {
				t.Error("provider admitted despite rejected participant request or terminal")
				return nil
			})
			if err == nil || out.ParticipantRequest != nil {
				t.Fatalf("unsafe pickup transition: %+v, %v", out, err)
			}
		})
	}
}
