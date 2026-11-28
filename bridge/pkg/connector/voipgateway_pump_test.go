package connector

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"slices"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestPumpAudioInvalidThenValid(t *testing.T) {
	b := voipbridge.NewMediaBus(4)
	bad := make([]float32, 960)
	bad[0] = float32(math.NaN())
	good := make([]float32, 960)
	good[0] = 0.25
	good[len(good)-1] = -0.5
	if b.WriteFrame(bad) != nil || b.WriteFrame(good) != nil {
		t.Fatal("queue")
	}
	a, z := net.Pipe()
	defer a.Close()
	defer z.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&WhatsAppClient{}).pumpWhatsAppAudio(ctx, cancel, rtcwire.NewPeer(a, a), "call", b)
	}()
	if err := z.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	msg, e := rtcwire.Read(z)
	if e != nil {
		t.Fatal(e)
	}
	samples, e := rtcwire.DecodePCM(msg.Data)
	if e != nil || !slices.Equal(samples, good) || msg.CallID != "call" || msg.Type != "whatsapp_audio" {
		t.Fatal("wrong audio")
	}
	if ctx.Err() != nil {
		t.Fatal("call cancelled")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("pump stuck")
	}
}
func TestPumpVideoResync(t *testing.T) {
	b := voipbridge.NewMediaBus(4)
	if !b.TryVideo(voipbridge.EncodedVideoFrame{Data: []byte{1}, Generation: 1}) ||
		!b.TryVideo(voipbridge.EncodedVideoFrame{Data: []byte{0, 0, 1, 0x41}, Generation: 1}) {
		t.Fatal("initial video queue rejected frames")
	}
	a, z := net.Pipe()
	defer a.Close()
	defer z.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&WhatsAppClient{}).pumpWhatsAppVideo(ctx, cancel, rtcwire.NewPeer(a, a), "call", b)
	}()
	deadline := time.After(time.Second)
	for !b.TakeVideoResync() {
		select {
		case <-deadline:
			t.Fatal("no resync")
		case <-time.After(time.Millisecond):
		}
	}
	fresh := []byte{0, 0, 1, 0x65}
	if !b.TryVideo(voipbridge.EncodedVideoFrame{Data: fresh, Generation: 2, Timestamp: 90000, Orientation: 2}) {
		t.Fatal("fresh frame rejected")
	}
	if err := z.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	msg, e := rtcwire.Read(z)
	if e != nil || msg.Type != "whatsapp_video" || msg.CallID != "call" || msg.Generation != 2 ||
		msg.Timestamp != 90000 || msg.Orientation != 2 || !bytes.Equal(msg.Data, fresh) {
		t.Fatalf("wrong video: %+v %v", msg, e)
	}
	if ctx.Err() != nil {
		t.Fatal("call cancelled")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("pump stuck")
	}
}

func TestAwaitRTCRelay(t *testing.T) {
	ready := func() bool { return true }
	notReady := func() bool { return false }
	if err := awaitRTCRelay(context.Background(), time.Second, time.Millisecond, ready, notReady); err != nil {
		t.Fatal(err)
	}
	if err := awaitRTCRelay(context.Background(), time.Second, time.Millisecond, ready, ready); err == nil {
		t.Fatal("ended call accepted as ready")
	}
	if err := awaitRTCRelay(context.Background(), 5*time.Millisecond, time.Millisecond, notReady, notReady); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected timeout: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := awaitRTCRelay(ctx, time.Second, time.Millisecond, ready, notReady); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation ignored: %v", err)
	}
}

func TestCheckRTCEarlyAnswer(t *testing.T) {
	reading := make(chan error, 1)
	if err := checkRTCEarlyAnswer(reading); err != nil {
		t.Fatal(err)
	}
	reading <- nil
	if err := checkRTCEarlyAnswer(reading); err == nil {
		t.Fatal("accepted premature answer")
	}
	failure := errors.New("worker disconnected")
	reading <- failure
	if err := checkRTCEarlyAnswer(reading); !errors.Is(err, failure) {
		t.Fatalf("lost worker failure: %v", err)
	}
}

func TestAwaitRTCRelayCancellationDuringReady(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := awaitRTCRelay(ctx, time.Second, time.Millisecond, func() bool {
		cancel()
		return true
	}, func() bool { return false }); !errors.Is(err, context.Canceled) {
		t.Fatalf("readiness won over cancellation: %v", err)
	}
}

func TestAwaitRTCRelayEndDuringReady(t *testing.T) {
	ended := false
	if err := awaitRTCRelay(context.Background(), time.Second, time.Millisecond, func() bool {
		ended = true
		return true
	}, func() bool { return ended }); err == nil {
		t.Fatal("readiness won over terminal state")
	}
}

func TestOutgoingRelayGateRejectsAnswerQueuedDuringReadiness(t *testing.T) {
	reading := make(chan error, 1)
	err := awaitRTCRelayWithReader(context.Background(), time.Second, time.Millisecond, func() bool {
		reading <- nil
		return true
	}, func() bool { return false }, reading)
	if err == nil {
		t.Fatal("relay readiness accepted a premature worker answer")
	}
}

func TestOutgoingRelayGatePreservesWorkerError(t *testing.T) {
	reading := make(chan error, 1)
	failure := errors.New("worker ended admission")
	err := awaitRTCRelayWithReader(context.Background(), time.Second, time.Millisecond, func() bool {
		reading <- failure
		return false
	}, func() bool { return false }, reading)
	if !errors.Is(err, failure) {
		t.Fatalf("worker failure lost: %v", err)
	}
}

func TestOutgoingRelayGatePreservesWorkerErrorWithCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reading := make(chan error, 1)
	failure := errors.New("worker ended admission")
	reading <- failure
	cancel()
	err := awaitRTCRelayWithReader(ctx, time.Second, time.Millisecond, func() bool { return false }, func() bool { return false }, reading)
	if !errors.Is(err, failure) || !errors.Is(err, context.Canceled) {
		t.Fatalf("lost worker failure or cancellation: %v", err)
	}
}

func TestRelayGateDeadlinePreservesTerminalOutcome(t *testing.T) {
	if err := rtcRelayGateCancellation(context.Background(), context.DeadlineExceeded, func() bool { return true }, nil); !errors.Is(err, errRTCRelayEnded) {
		t.Fatalf("deadline hid peer termination: %v", err)
	}
	reading := make(chan error, 1)
	failure := errors.New("worker admission revoked")
	reading <- failure
	if err := rtcRelayGateCancellation(context.Background(), context.DeadlineExceeded, func() bool { return false }, reading); !errors.Is(err, failure) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline hid worker failure: %v", err)
	}
}

func TestRTCPreAnswerPreservesRevocationAtTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reading := make(chan error, 1)
	if err := checkRTCPreAnswer(ctx, reading); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("worker admission revoked")
	reading <- failure
	cancel()
	if err := checkRTCPreAnswer(ctx, reading); !errors.Is(err, failure) || !errors.Is(err, context.Canceled) {
		t.Fatalf("lost pre-answer revocation: %v", err)
	}
}

func TestAwaitRTCMatrixAnswerPreservesTerminalOutcome(t *testing.T) {
	workerErr := errors.New("worker rejected media join")
	for i := 0; i < 100; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		reading := make(chan error, 1)
		reading <- workerErr
		cancel()
		if err := awaitRTCMatrixAnswer(ctx, reading); !errors.Is(err, workerErr) || !errors.Is(err, context.Canceled) {
			t.Fatalf("lost worker error or cancellation: %v", err)
		}
		reading <- nil
		if err := awaitRTCMatrixAnswer(ctx, reading); !errors.Is(err, context.Canceled) {
			t.Fatalf("accepted answer after cancellation: %v", err)
		}
	}
	reading := make(chan error, 1)
	reading <- nil
	if err := awaitRTCMatrixAnswer(context.Background(), reading); err != nil {
		t.Fatalf("rejected valid answer: %v", err)
	}
	close(reading)
	if err := awaitRTCMatrixAnswer(context.Background(), reading); !errors.Is(err, io.EOF) {
		t.Fatalf("closed reader accepted: %v", err)
	}
}

func TestRelayGatePreservesConcurrentWorkerAndPeerTermination(t *testing.T) {
	failure := errors.New("worker revoked call admission")
	for _, duringReady := range []bool{false, true} {
		reading := make(chan error, 1)
		ended := !duringReady
		if ended {
			reading <- failure
		}
		err := awaitRTCRelayWithReader(context.Background(), time.Second, time.Millisecond, func() bool {
			ended = true
			reading <- failure
			return true
		}, func() bool { return ended }, reading)
		if !errors.Is(err, failure) {
			t.Fatalf("worker termination lost (during readiness=%v): %v", duringReady, err)
		}
	}
}

func TestRTCGroupUpdateForwarding(t *testing.T) {
	future := time.Now().Add(time.Minute)
	valid := rtcGroupUpdate{targets: []string{"123@s.whatsapp.net"}, deadline: future}
	t.Run("expiry and local rejection do not retire sender", func(t *testing.T) {
		updates := make(chan rtcGroupUpdate, 3)
		updates <- rtcGroupUpdate{targets: []string{"expired"}, deadline: time.Now().Add(-time.Second)}
		updates <- rtcGroupUpdate{deadline: future}
		updates <- valid
		close(updates)
		var buffer bytes.Buffer
		wire := rtcwire.NewPeer(&buffer, &buffer)
		rejections := 0
		ctx := context.Background()
		err := forwardRTCGroupUpdates(ctx, updates, func(targets []string) error {
			return wire.SendContext(ctx, rtcwire.Message{Type: "group_check", CallID: "call", Targets: targets})
		}, func(err error) {
			if !rtcwire.IsLocalFrameError(err) {
				t.Fatalf("unexpected rejection: %v", err)
			}
			rejections++
		})
		if err != nil || rejections != 1 {
			t.Fatalf("forward result %v, rejected %d", err, rejections)
		}
		msg, err := wire.Read()
		if err != nil || msg.Type != "group_check" || msg.CallID != "call" || !slices.Equal(msg.Targets, valid.targets) || buffer.Len() != 0 {
			t.Fatalf("expected exactly one valid frame, got %+v: %v", msg, err)
		}
	})
	t.Run("transport failure reaches owner", func(t *testing.T) {
		updates := make(chan rtcGroupUpdate, 2)
		updates <- valid
		updates <- valid
		close(updates)
		a, z := net.Pipe()
		defer a.Close()
		z.Close()
		wire := rtcwire.NewPeer(a, a)
		ctx := context.Background()
		attempts := 0
		err := forwardRTCGroupUpdates(ctx, updates, func(targets []string) error {
			attempts++
			return wire.SendContext(ctx, rtcwire.Message{Type: "group_check", CallID: "call", Targets: targets})
		}, func(err error) { t.Fatalf("transport failure treated as local: %v", err) })
		if err == nil || rtcwire.IsLocalFrameError(err) || attempts != 1 {
			t.Fatalf("expected one failed transport attempt, got %d: %v", attempts, err)
		}
	})
	t.Run("cancellation prevents queued sends", func(t *testing.T) {
		updates := make(chan rtcGroupUpdate, 1)
		updates <- valid
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := forwardRTCGroupUpdates(ctx, updates, func([]string) error {
			t.Fatal("sent after cancellation")
			return nil
		}, func(err error) { t.Fatal(err) })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation, got %v", err)
		}
	})
}
