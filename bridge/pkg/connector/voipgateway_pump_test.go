package connector

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/whatsmeow/types"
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
		(&WhatsAppClient{}).pumpWhatsAppVideoUntil(ctx, ctx, cancel, rtcwire.NewPeer(a, a), "call", b, nil)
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

type videoEpochAtWrite struct {
	net.Conn
	beforeFirstWrite func()
}

func (w *videoEpochAtWrite) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() && w.beforeFirstWrite != nil {
		f := w.beforeFirstWrite
		w.beforeFirstWrite = nil
		f()
	}
	return w.Conn.SetWriteDeadline(deadline)
}

func TestPumpGroupVideoRechecksEpochAtWireWrite(t *testing.T) {
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	bus.ReconcileParticipantRoster(7, 1, []voipbridge.ParticipantRosterDevice{{Device: "device", ParticipantID: "participant", HasPID: true}})
	bus.ReconcileParticipantEpoch(7, 6, true)
	src, dst := net.Pipe()
	defer src.Close()
	defer dst.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	old := []byte{0, 0, 1, 0x65, 1}
	fresh := []byte{0, 0, 1, 0x65, 2}
	if !bus.TryGroupVideo(bus.GroupVideoRevision(7, 6), voipbridge.EncodedVideoFrame{Data: old, Generation: 1}) {
		t.Fatal("initial frame not queued")
	}
	w := &videoEpochAtWrite{Conn: src, beforeFirstWrite: func() {
		bus.ReconcileParticipantEpoch(7, 7, true)
		if !bus.TryGroupVideo(bus.GroupVideoRevision(7, 7), voipbridge.EncodedVideoFrame{Data: fresh, Generation: 2}) {
			t.Error("new epoch could not queue video")
		}
	}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&WhatsAppClient{}).pumpWhatsAppVideoUntil(ctx, ctx, cancel, rtcwire.NewPeer(src, w), "call", bus, nil)
	}()
	if err := dst.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	msg, err := rtcwire.Read(dst)
	if err != nil || msg.Type != "whatsapp_video" || msg.Generation != 2 || !bytes.Equal(msg.Data, fresh) {
		t.Fatalf("first wire frame was not from current epoch: %+v, %v", msg, err)
	}
	if ctx.Err() != nil || bus.TakeVideoResync() {
		t.Fatal("discarding expired media interrupted the replacement stream")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("video pump did not stop")
	}
}

func TestSupersededParticipantProposalKeepsOnlyUnswitchedAggregate(t *testing.T) {
	for _, switched := range []bool{false, true} {
		name := "first_proposal"
		if switched {
			name = "after_independent_transition"
		}
		t.Run(name, func(t *testing.T) {
			bus := voipbridge.NewMediaBus(2)
			defer bus.Close()
			d := voipbridge.ParticipantRosterDevice{Device: "a", ParticipantID: "id-a", PID: 1, HasPID: true}
			bus.ReconcileParticipantRoster(7, 1, []voipbridge.ParticipantRosterDevice{d})
			bus.ReconcileParticipantEpoch(7, 6, true)
			generation, revision, _, _, _ := bus.ParticipantRosterSnapshot()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			src, dst := net.Pipe()
			defer src.Close()
			defer dst.Close()
			w := &videoEpochAtWrite{Conn: src, beforeFirstWrite: func() {
				bus.ReconcileParticipantEpoch(7, 7, true)
			}}
			h := (&WhatsAppClient{}).startGatewayParticipantTransition(ctx, cancel, rtcwire.NewPeer(src, w), "call", bus, nil, true)
			defer func() {
				cancel()
				// On a fatal transition the timer is also stopped by parent
				// cancellation, just as in the production gateway.
				h.pumps.Wait()
			}()
			if switched {
				h.stopReads()
				h.pumps.Wait()
				h.lastGeneration = uint64(7)<<32 | 5
			}
			result := make(chan error, 1)
			go func() {
				result <- h.proposeParticipantRoster(
					rtcwire.Message{Type: "matrix_participant_request", CallID: "call", Group: true},
					rtcwire.Message{Type: "whatsapp_participant_roster", CallID: "call", Group: true, Generation: generation,
						ParticipantBindings: []rtcwire.ParticipantBinding{{Device: d.Device, ParticipantID: d.ParticipantID, GhostMXID: "@ghost:example.invalid"}}},
					revision,
				)
			}()
			deadline := time.Now().Add(time.Second)
			if err := dst.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			r, err := rtcwire.Read(dst)
			select {
			case resultErr := <-result:
				if err != nil || resultErr != nil || r.Type != "whatsapp_participant_unavailable" {
					t.Fatalf("superseded roster should be refused locally: %s, read=%v, offer=%v", r.Type, err, resultErr)
				}
			case <-time.After(time.Second):
				t.Fatal("proposal did not finish")
			}
			if h.offer != nil || h.deadline != nil || h.stopDeadline != nil || ctx.Err() != nil {
				t.Fatal("no-write refusal left pending approval or canceled call")
			}
			if resync := bus.TakeVideoResync(); resync == switched {
				t.Fatalf("unexpected GOP restart request: switched=%v resync=%v", switched, resync)
			}
			if !bus.TryGroupVideo(bus.GroupVideoRevision(7, 7), voipbridge.EncodedVideoFrame{Data: []byte{0, 0, 1, 0x65}, Generation: 1}) {
				t.Fatal("fresh video failed to queue")
			}
			if switched {
				if err := dst.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
					t.Fatal(err)
				}
				if next, err := rtcwire.Read(dst); err == nil {
					t.Fatalf("aggregate revived after transition: %s", next.Type)
				}
			} else if next, err := rtcwire.Read(dst); err != nil || next.Type != "whatsapp_video" {
				t.Fatalf("aggregate did not resume: %s, %v", next.Type, err)
			}
		})
	}
}

func TestAggregateCameraStopWithoutNewFrames(t *testing.T) {
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	a := types.NewJID("100", types.HiddenUserServer)
	a.Device = 1
	b := a
	b.Device = 2
	sourceA := voipbridge.GroupCameraSource{Device: a, PID: 1, Roster: 7}
	sourceB := voipbridge.GroupCameraSource{Device: b, PID: 2, Roster: 7}
	bus.ReconcileParticipantRoster(7, 1, []voipbridge.ParticipantRosterDevice{
		{Device: a.String(), ParticipantID: "a", PID: 1, HasPID: true},
		{Device: b.String(), ParticipantID: "b", PID: 2, HasPID: true},
	})
	bus.ReconcileParticipantEpoch(7, 7, true)
	queue := func(src voipbridge.GroupCameraSource, g uint64) {
		t.Helper()
		if !bus.TryGroupVideo(bus.GroupVideoRevision(7, 7), voipbridge.EncodedVideoFrame{
			Data: []byte{0, 0, 1, 0x65}, Generation: g, GroupCamera: src,
		}) {
			t.Fatal("fixture could not queue video")
		}
	}
	src, dst := net.Pipe()
	defer src.Close()
	defer dst.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var cameraOff atomic.Uint32
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&WhatsAppClient{}).pumpWhatsAppVideoUntil(ctx, ctx, cancel, rtcwire.NewPeer(src, src), "call", bus, &aggregateCameraMonitor{cameraStopped: func(source voipbridge.GroupCameraSource) bool {
			return source.Roster == 7 && ((source == sourceA && cameraOff.Load() == 1) || (source == sourceB && cameraOff.Load() == 2))
		}})
	}()
	read := func(d time.Duration) (rtcwire.Message, error) {
		t.Helper()
		if err := dst.SetReadDeadline(time.Now().Add(d)); err != nil {
			t.Fatal(err)
		}
		return rtcwire.Read(dst)
	}
	queue(sourceA, 1)
	if msg, err := read(time.Second); err != nil || msg.Type != "whatsapp_video" || msg.Generation != 1 {
		t.Fatalf("initial picture not forwarded: %+v %v", msg, err)
	}
	cameraOff.Store(2)
	if msg, err := read(250 * time.Millisecond); err == nil {
		t.Fatalf("another device switched off the selected camera: %+v", msg)
	}
	cameraOff.Store(1)
	if msg, err := read(600 * time.Millisecond); err != nil || msg.Type != "whatsapp_video_state" || msg.State != 6 {
		t.Fatalf("selected camera did not withdraw without a new frame: %+v %v", msg, err)
	}
	if !bus.TakeVideoResync() {
		t.Fatal("withdrawal did not request an independently decodable restart")
	}
	queue(sourceB, 2)
	if msg, err := read(time.Second); err != nil || msg.Type != "whatsapp_video" || msg.Generation != 2 {
		t.Fatalf("another active camera could not take over: %+v %v", msg, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("group video pump did not exit")
	}
}

func TestPumpMixedGroupPCMFencesRevokedFrameBeforeWireWrite(t *testing.T) {
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	src, dst := net.Pipe()
	defer src.Close()
	defer dst.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var scope atomic.Uint32
	scope.Store(1)
	old := make([]float32, voipbridge.AudioFrameSamples)
	old[0] = 0.75
	fresh := make([]float32, voipbridge.AudioFrameSamples)
	fresh[0] = 0.25
	if err := bus.WriteGroupPCM(old, func() bool { return scope.Load() == 1 }); err != nil {
		t.Fatal(err)
	}
	w := &videoEpochAtWrite{Conn: src, beforeFirstWrite: func() {
		scope.Store(2)
		if err := bus.WriteGroupPCM(fresh, func() bool { return scope.Load() == 2 }); err != nil {
			t.Error(err)
		}
	}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&WhatsAppClient{}).pumpWhatsAppAudio(ctx, cancel, rtcwire.NewPeer(src, w), "call", bus)
	}()
	if err := dst.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	msg, err := rtcwire.Read(dst)
	if err != nil || msg.Type != "whatsapp_audio" {
		t.Fatalf("no new audio on wire: %v", err)
	}
	samples, err := rtcwire.DecodePCM(msg.Data)
	if err != nil || !slices.Equal(samples, fresh) {
		t.Fatalf("revoked group PCM reached wire: samples=%v, error=%v", samples[:min(len(samples), 3)], err)
	}
	if ctx.Err() != nil {
		t.Fatal("skipping obsolete audio stopped the call")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("audio pump did not exit")
	}
}

func TestPumpGroupVideoRejectsFormerRoleBeforeWorkerWrite(t *testing.T) {
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	bus.ReconcileParticipantRoster(7, 1, []voipbridge.ParticipantRosterDevice{{Device: "device", ParticipantID: "peer", PID: 17, HasPID: true}})
	bus.ReconcileParticipantEpoch(7, 7, true)
	revision := bus.GroupVideoRevision(7, 7)
	sender := types.NewJID("123", types.HiddenUserServer)
	device := sender
	device.Device = 1
	source := voipbridge.GroupCameraSource{Device: device, PID: 17, Roster: 7}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src, dst := net.Pipe()
	defer src.Close()
	defer dst.Close()
	var role atomic.Uint64
	role.Store(1)
	push := func(v uint64) {
		if !bus.TryGroupVideo(revision, voipbridge.EncodedVideoFrame{Data: []byte{0, 0, 1, 0x65, byte(v)}, Generation: v,
			GroupCamera: source, GroupRole: voipbridge.GroupVideoRole{Sender: sender, Revision: v, ScreenShare: v == 2}}) {
			t.Error("fixture picture could not queue")
		}
	}
	push(1)
	w := &videoEpochAtWrite{Conn: src, beforeFirstWrite: func() {
		role.Store(2)
		push(2)
	}}
	monitor := &aggregateCameraMonitor{
		cameraStopped: func(voipbridge.GroupCameraSource) bool { return false },
		roleCurrent: func(got voipbridge.GroupCameraSource, r voipbridge.GroupVideoRole) bool {
			return got == source && r.Revision == role.Load() && r.ScreenShare == (r.Revision == 2)
		},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&WhatsAppClient{}).pumpWhatsAppVideoUntil(ctx, ctx, cancel, rtcwire.NewPeer(src, w), "call", bus, monitor)
	}()
	if err := dst.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := rtcwire.Read(dst)
	if err != nil || got.Type != "whatsapp_video" || got.Generation != 2 {
		t.Fatalf("previous role escaped to worker: type=%s generation=%d err=%v", got.Type, got.Generation, err)
	}
	if ctx.Err() != nil {
		t.Fatal("role rollover interrupted the call")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("video pump did not exit")
	}
}

func TestRTCGatewayMediaRequiresOriginalCallHandle(t *testing.T) {
	stale, current := &meowcaller.Call{}, &meowcaller.Call{}
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	wa := &WhatsAppClient{
		callingAttachment: callingAttachment{voipCalls: map[string]*meowcaller.Call{"call": current},
			voipMedia: map[string]*voipbridge.MediaBus{"call": bus}},
	}
	if got, err := wa.attachVoIPMedia("call", stale); got != nil || !errors.Is(err, ErrVoIPCallNotFound) {
		t.Fatalf("retired gateway attached to the current bus: %p, %v", got, err)
	}
	if got, found := wa.currentVoIPMedia("call", stale); got != nil || found {
		t.Fatal("retired gateway resolved the current media bus")
	}
	if got, err := wa.attachVoIPMedia("call", current); got != bus || err != nil {
		t.Fatalf("current gateway could not attach: %p, %v", got, err)
	}
	if got, found := wa.currentVoIPMedia("call", current); got != bus || !found {
		t.Fatal("current gateway could not resolve the media bus")
	}
}

func TestRTCGatewayClosesWorkerBeforeProviderSettlement(t *testing.T) {
	bridge, worker := net.Pipe()
	defer bridge.Close()
	defer worker.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := worker.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	// Assert from inside the provider operation, not after it returns.
	settlementErr := errors.New("provider terminal result unknown")
	err := settleRTCProviderCall(cancel, bridge, func() error {
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Error("media context was still active inside provider settlement")
		}
		var packet [1]byte
		if _, err := worker.Read(packet[:]); !errors.Is(err, io.EOF) {
			t.Errorf("worker was not disconnected before provider settlement: %v", err)
		}
		return settlementErr
	})
	if !errors.Is(err, settlementErr) {
		t.Fatalf("provider error was lost: %v", err)
	}
}

func TestUnnegotiatedGroupVideoDoesNotStopAudioSession(t *testing.T) {
	role := outboundVideoRole{generation: 2, lastGeneration: 2}
	if role.declineUnavailable(io.ErrUnexpectedEOF) || !role.acceptsFrame(2) {
		t.Fatal("ordinary transport errors must not be treated as unavailable video")
	}
	if !role.declineUnavailable(meowcaller.ErrGroupVideoUnavailable) || role.acceptsFrame(2) || role.acceptsFrame(0) {
		t.Fatal("unavailable video was not fenced without a session error")
	}
}

func TestParticipantDeclineResumesOnlyOriginalAggregate(t *testing.T) {
	for _, started := range []bool{false, true} {
		name := "before_independent"
		if started {
			name = "after_independent"
		}
		t.Run(name, func(t *testing.T) {
			bus := voipbridge.NewMediaBus(2)
			defer bus.Close()
			device := voipbridge.ParticipantRosterDevice{Device: "a", ParticipantID: "id-a", PID: 1, HasPID: true}
			bus.ReconcileParticipantRoster(7, 1, []voipbridge.ParticipantRosterDevice{device})
			bus.ReconcileParticipantEpoch(7, 6, true)
			generation, revision, _, _, _ := bus.ParticipantRosterSnapshot()
			ctx, cancel := context.WithCancel(context.Background())
			src, dst := net.Pipe()
			defer src.Close()
			defer dst.Close()
			h := (&WhatsAppClient{}).startGatewayParticipantTransition(ctx, cancel, rtcwire.NewPeer(src, src), "call", bus, nil, true)
			defer func() { cancel(); h.pumps.Wait() }()
			h.independentStarted = started
			bindings := []rtcwire.ParticipantBinding{{Device: device.Device, ParticipantID: device.ParticipantID, GhostMXID: "@ghost:example.invalid"}}
			request := rtcwire.Message{Type: "matrix_participant_request", CallID: "call", Group: true}
			proposal := rtcwire.Message{Type: "whatsapp_participant_roster", CallID: "call", Group: true, Generation: generation, ParticipantBindings: bindings}
			offered := make(chan error, 1)
			go func() { offered <- h.proposeParticipantRoster(request, proposal, revision) }()
			if err := dst.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			offer, err := rtcwire.Read(dst)
			if err != nil || offer.Type != proposal.Type || offer.Generation != generation || !slices.Equal(offer.ParticipantBindings, bindings) {
				t.Fatalf("unexpected proposal: %+v, %v", offer, err)
			}
			if err := <-offered; err != nil {
				t.Fatal(err)
			}
			decline := offer
			decline.Type = "matrix_participant_decline"
			decline.Generation--
			if err := h.handle(decline); err == nil || h.offer == nil {
				t.Fatal("mismatched decline accepted")
			}
			decline.Generation++
			oldAudio := make([]float32, 960)
			oldAudio[0] = -0.25
			if err := bus.WriteFrame(oldAudio); err != nil {
				t.Fatal(err)
			}
			if !bus.TryGroupVideo(bus.GroupVideoRevision(7, 6), voipbridge.EncodedVideoFrame{Data: []byte{0, 0, 1, 0x65}, Generation: 1}) {
				t.Fatal("video did not queue during paused aggregate")
			}
			if err := h.handle(decline); (err != nil) != started {
				t.Fatalf("initial decline behaviour after independent=%v: %v", started, err)
			}
			if started {
				if h.aggregateRetained || bus.TakeVideoResync() {
					t.Fatal("decline after independent publication reenabled aggregate")
				}
				return
			}
			if !h.aggregateRetained || h.offer != nil || h.deadline != nil || h.stopDeadline != nil || ctx.Err() != nil || !bus.TakeVideoResync() {
				t.Fatal("decline did not clear the proposal and request a clean restart")
			}
			if err := h.handle(decline); err == nil {
				t.Fatal("replayed decline accepted")
			}
			reply := make(chan error, 1)
			go func() { reply <- h.handle(request) }()
			if response, err := rtcwire.Read(dst); err != nil || response.Type != "whatsapp_participant_unavailable" {
				t.Fatalf("renegotiated a deliberately retained aggregate: %+v, %v", response, err)
			}
			if err := <-reply; err != nil {
				t.Fatal(err)
			}
			pcm := make([]float32, 960)
			pcm[0] = 0.25
			if err := bus.WriteFrame(pcm); err != nil {
				t.Fatal(err)
			}
			frame, err := rtcwire.Read(dst)
			if err != nil || frame.Type != "whatsapp_audio" {
				t.Fatalf("original audio did not resume: %s, %v", frame.Type, err)
			}
			decoded, err := rtcwire.DecodePCM(frame.Data)
			if err != nil || !slices.Equal(decoded, pcm) {
				t.Fatalf("aggregate PCM changed: %v", err)
			}
		})
	}
}
