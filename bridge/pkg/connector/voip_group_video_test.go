package connector

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge"
)

func TestGroupVideoSourceSelectorKeepsOneEncoderUntilStale(t *testing.T) {
	now := time.Unix(100, 0)
	sel := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	idr := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	delta := []byte{0, 0, 1, 65, 1}
	requests := 0
	feed := func(user string, au []byte, offset time.Duration, ts uint32) {
		sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: user, Timestamp: ts, AccessUnit: au, RequestKeyframe: func() { requests++ }}, now.Add(offset), bus)
	}
	feed("A", idr, 0, 4000)
	feed("B", idr, time.Second, 90)
	feed("A", delta, 1500*time.Millisecond, 7000)
	feed("B", delta, 4*time.Second, 180)
	feed("B", idr, 4100*time.Millisecond, 270)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if requests != 1 || a.Generation != 1 || b.Generation != 1 || b.Timestamp-a.Timestamp != 3000 || c.Generation != 2 || sel.source.participant != "B" {
		t.Fatalf("PLI=%d generations %d/%d/%d", requests, a.Generation, b.Generation, c.Generation)
	}
}

func TestGroupVideoSourceSelectorRTPWrapAndReordering(t *testing.T) {
	now := time.Unix(100, 0)
	sel := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(8)
	defer bus.Close()
	idr := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	delta := []byte{0, 0, 1, 65, 1}
	feed := func(au []byte, offset time.Duration, ts uint32) {
		sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: "A", Timestamp: ts, AccessUnit: au}, now.Add(offset), bus)
	}
	feed(idr, 0, 0xfffffff0)
	feed(delta, time.Millisecond, 0x20)
	feed(delta, 2*time.Millisecond, 0x20)
	feed(delta, 3*time.Millisecond, 0xfffffff5)
	if sel.lastRTP != 0x20 || !sel.lastFrame.Equal(now.Add(time.Millisecond)) {
		t.Fatal("stale access unit updated source state")
	}
	feed(delta, 4*time.Millisecond, 0x50)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for i, want := range []uint64{4, 52, 100} {
		got, err := bus.NextVideoFromWhatsApp(ctx)
		if err != nil || got.Timestamp != want || got.Generation != 1 {
			t.Fatalf("frame %d: %+v %v", i, got, err)
		}
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel2()
	if _, err := bus.NextVideoFromWhatsApp(ctx2); err == nil {
		t.Fatal("stale access unit reached media queue")
	}
}

func TestGroupVideoSourceSelectorRestartAfterTimestampReset(t *testing.T) {
	now := time.Unix(100, 0)
	sel := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	idr := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	feed := func(at time.Time, ts uint32) {
		sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: "A", Timestamp: ts, AccessUnit: idr}, at, bus)
	}
	feed(now.Add(-time.Millisecond), 90000)
	feed(now.Add(3*time.Second), 100)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || a.Timestamp != 4 {
		t.Fatalf("initial clock: %+v %v", a, err)
	}
	b, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || b.Timestamp != 270000 || b.Generation != 2 {
		t.Fatalf("restart clock: %+v %v", b, err)
	}
}

func TestGroupVideoSourceSelectorRejectedFrameDoesNotExtendHold(t *testing.T) {
	now := time.Unix(100, 0)
	sel := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(1)
	defer bus.Close()
	idr := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	delta := []byte{0, 0, 1, 65, 1}
	feed := func(user string, au []byte, offset time.Duration, ts uint32) {
		sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: user, Timestamp: ts, AccessUnit: au}, now.Add(offset), bus)
	}
	feed("A", idr, 0, 100)
	feed("A", delta, 1900*time.Millisecond, 200)
	if !sel.waiting || !sel.lastFrame.Equal(now) || sel.lastRTP != 100 || sel.clock != 4 {
		t.Fatalf("rejected frame extended ownership: %+v", sel)
	}
	feed("B", idr, 2100*time.Millisecond, 10)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	f, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || f.Generation != 2 || sel.source.participant != "B" {
		t.Fatalf("replacement frame: %+v %v, source=%+v", f, err, sel.source)
	}
}

func TestGroupVideoSourceSelectorRejectedInitialFrameDoesNotClaimSource(t *testing.T) {
	now := time.Unix(100, 0)
	sel := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(1)
	defer bus.Close()
	if !bus.TryVideo(voipbridge.EncodedVideoFrame{Data: []byte{1}}) {
		t.Fatal("prefill failed")
	}
	idr := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: "A", Timestamp: 100, AccessUnit: idr}, now, bus)
	if sel.generation != 0 || !sel.lastFrame.IsZero() || sel.source.participant != "" {
		t.Fatal("rejected frame claimed source")
	}
	sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: "B", Timestamp: 200, AccessUnit: idr}, now.Add(time.Millisecond), bus)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	f, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || f.Generation != 1 || sel.source.participant != "B" {
		t.Fatalf("replacement frame: %+v %v", f, err)
	}
}

func TestGroupVideoSourceSelectorParameterOnlyDoesNotAdvanceClock(t *testing.T) {
	now := time.Unix(100, 0)
	sel := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(8)
	defer bus.Close()
	idr := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	params := []byte{0, 0, 1, 103, 2, 0, 0, 1, 104, 2}
	picture := []byte{0, 0, 1, 101, 1}
	delta := []byte{0, 0, 1, 65, 1}
	feed := func(user string, au []byte, offset time.Duration, ts uint32) {
		sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: user, Timestamp: ts, AccessUnit: au}, now.Add(offset), bus)
	}
	feed("A", idr, 0, 100)
	feed("A", params, time.Second, 200)
	if !sel.waiting || sel.lastRTP != 100 || !sel.lastFrame.Equal(now) || sel.clock != 4 {
		t.Fatalf("parameter-only unit changed picture state: %+v", sel)
	}
	feed("A", delta, time.Second, 200)
	if !sel.waiting || sel.lastRTP != 100 {
		t.Fatal("dependent picture admitted after parameter change")
	}
	feed("A", picture, time.Second, 200)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || first.Generation != 1 {
		t.Fatalf("first picture: %+v %v", first, err)
	}
	second, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || second.Generation != 2 || second.Timestamp != 90000 || !bytes.Contains(second.Data, []byte{103, 2}) || !bytes.Contains(second.Data, []byte{104, 2}) {
		t.Fatalf("restarted picture: %+v %v", second, err)
	}
}

func TestGroupVideoSourceSelectorParameterOnlyCannotHoldSource(t *testing.T) {
	now := time.Unix(100, 0)
	sel := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(8)
	defer bus.Close()
	params := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1}
	idr := []byte{0, 0, 1, 101, 1}
	feed := func(user string, au []byte, offset time.Duration, ts uint32) {
		sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: user, Timestamp: ts, AccessUnit: au}, now.Add(offset), bus)
	}
	feed("A", params, 0, 100)
	if sel.generation != 0 || !sel.lastFrame.IsZero() {
		t.Fatal("parameters claimed ownership")
	}
	feed("A", idr, 0, 100)
	feed("A", params, 1900*time.Millisecond, 200)
	if sel.waiting || !sel.lastFrame.Equal(now) {
		t.Fatal("unchanged parameters extended ownership")
	}
	feed("B", params, 2100*time.Millisecond, 300)
	feed("B", idr, 2100*time.Millisecond, 300)
	if sel.source.participant != "B" || sel.generation != 2 {
		t.Fatalf("replacement blocked: %+v", sel)
	}
}

func TestGroupVideoSourceSelectorInBandParameterChangeRequiresIDR(t *testing.T) {
	now := time.Unix(100, 0)
	sel := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(8)
	defer bus.Close()
	initial := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	changedDelta := []byte{0, 0, 1, 103, 2, 0, 0, 1, 104, 2, 0, 0, 1, 65, 1}
	changedIDR := []byte{0, 0, 1, 103, 3, 0, 0, 1, 104, 3, 0, 0, 1, 101, 1}
	requests := 0
	feed := func(au []byte, offset time.Duration, ts uint32) {
		sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: "A", Timestamp: ts, AccessUnit: au, RequestKeyframe: func() { requests++ }}, now.Add(offset), bus)
	}
	feed(initial, 0, 100)
	feed(changedDelta, time.Millisecond, 200)
	if !sel.waiting || sel.generation != 1 || sel.lastRTP != 100 || requests != 1 {
		t.Fatalf("dependent picture admitted after in-band change: %+v, requests=%d", sel, requests)
	}
	feed(changedIDR, 2*time.Millisecond, 300)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || first.Generation != 1 {
		t.Fatalf("initial: %+v %v", first, err)
	}
	second, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || second.Generation != 2 || !bytes.Contains(second.Data, []byte{103, 3}) || !bytes.Contains(second.Data, []byte{104, 3}) {
		t.Fatalf("restart: %+v %v", second, err)
	}
	if sel.waiting || sel.lastRTP != 300 {
		t.Fatalf("restart failed: %+v", sel)
	}
}

func TestGroupVideoSourceSelectorOversizedParametersInvalidateCache(t *testing.T) {
	for _, nalType := range []byte{103, 104} {
		t.Run(fmt.Sprint(nalType), func(t *testing.T) {
			now := time.Unix(100, 0)
			sel := groupVideoSourceSelector{started: now}
			bus := voipbridge.NewMediaBus(8)
			defer bus.Close()
			initial := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
			oversized := append([]byte{0, 0, 1, nalType}, bytes.Repeat([]byte{2}, 4096)...)
			oversized = append(oversized, 0, 0, 1, 101, 1)
			idrOnly := []byte{0, 0, 1, 101, 1}
			requests := 0
			feed := func(participant string, au []byte, ts uint32) {
				sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: participant, Timestamp: ts, AccessUnit: au, RequestKeyframe: func() { requests++ }}, now.Add(time.Duration(ts)*time.Millisecond), bus)
			}
			feed("A", initial, 1)
			feed("B", oversized, 2)
			if sel.waiting || requests != 0 {
				t.Fatal("inactive source disrupted active source")
			}
			feed("A", oversized, 3)
			feed("A", idrOnly, 4)
			if !sel.waiting || sel.generation != 1 || sel.lastRTP != 1 || requests != 2 {
				t.Fatalf("invalid parameter or incomplete restart admitted: %+v, requests=%d", sel, requests)
			}
			feed("A", initial, 5)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			for _, generation := range []uint64{1, 2} {
				frame, err := bus.NextVideoFromWhatsApp(ctx)
				if err != nil || frame.Generation != generation || len(frame.Data) > 100 {
					t.Fatalf("frame: %+v %v", frame, err)
				}
			}
			if sel.waiting || sel.lastRTP != 5 {
				t.Fatal("valid recovery did not complete")
			}
			shortCtx, shortCancel := context.WithTimeout(context.Background(), time.Millisecond)
			defer shortCancel()
			if _, err := bus.NextVideoFromWhatsApp(shortCtx); err == nil {
				t.Fatal("unexpected extra frame")
			}
		})
	}
}

func TestGroupVideoSourceSelectorRejectsReorderedParametersDuringRecovery(t *testing.T) {
	now := time.Unix(100, 0)
	sel := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(8)
	defer bus.Close()
	old := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	params := []byte{0, 0, 1, 103, 2, 0, 0, 1, 104, 2}
	idr := []byte{0, 0, 1, 101, 1}
	feed := func(au []byte, ts uint32, offset time.Duration) {
		sel.forward(meowcaller.ParticipantVideoFrame{ParticipantID: "A", Timestamp: ts, AccessUnit: au}, now.Add(offset), bus)
	}
	feed(old, 100, 0)
	feed(params, 200, time.Millisecond)
	feed(old, 150, 2*time.Millisecond)
	feed(old, 100, 3*time.Millisecond)
	if !sel.waiting || sel.generation != 1 || sel.observedRTP != 200 {
		t.Fatalf("reordered IDR interrupted recovery: %+v", sel)
	}
	feed(idr, 200, 4*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := bus.NextVideoFromWhatsApp(ctx); err != nil {
		t.Fatal(err)
	}
	frame, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || frame.Generation != 2 || !bytes.Contains(frame.Data, []byte{103, 2}) || !bytes.Contains(frame.Data, []byte{104, 2}) {
		t.Fatalf("recovered with wrong parameters: %+v %v", frame, err)
	}
	if sel.waiting || sel.lastRTP != 200 {
		t.Fatal("recovery did not finish")
	}
}

func TestAggregateGroupVideoRevokesQueuedAndLateEpochFrames(t *testing.T) {
	now := time.Unix(100, 0)
	bus := voipbridge.NewMediaBus(8)
	defer bus.Close()
	sel := groupVideoSourceSelector{started: now}
	commit := func(roster, key uint32) {
		bus.ReconcileParticipantRoster(roster, uint64(roster), []voipbridge.ParticipantRosterDevice{
			{Device: "123:4@s.whatsapp.net", ParticipantID: "A", PID: 21, HasPID: true},
		})
		bus.ReconcileParticipantEpoch(roster, key, true)
	}
	idr := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	delta := []byte{0, 0, 1, 65, 1}
	feed := func(roster, key, rtpTime uint32, offset time.Duration, payload []byte, orientation int) {
		sel.forward(meowcaller.ParticipantVideoFrame{
			Epoch:         meowcaller.ParticipantMediaEpoch{RosterTransaction: roster, KeyTransaction: key, Valid: true},
			ParticipantID: "A", SSRC: 9, Timestamp: rtpTime, AccessUnit: payload, Orientation: orientation,
		}, now.Add(offset), bus)
	}
	read := func() voipbridge.EncodedVideoFrame {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		frame, err := bus.NextVideoFromWhatsApp(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}
	commit(4, 3)
	feed(4, 3, 100, 0, idr, 1)
	initial := read()
	if initial.Orientation != 1 || initial.Generation != 1 {
		t.Fatalf("initial authenticated picture not admitted: %+v", initial)
	}
	feed(4, 3, 101, time.Millisecond, delta, 1)              // left queued
	commit(4, 4)                                             // key rollover, same source identity/SSRC
	feed(4, 3, 102, 2*time.Millisecond, idr, 1)              // late complete old-epoch frame
	feed(4, 4, 103, 3*time.Millisecond, idr[len(idr)-5:], 2) // no SPS/PPS in new epoch
	feed(4, 4, 104, 4*time.Millisecond, idr, 3)
	fresh := read()
	if fresh.Orientation != 3 || fresh.Generation != 2 || fresh.Timestamp <= initial.Timestamp {
		t.Fatalf("first picture after key rollover used stale data or parameters: %+v", fresh)
	}
	feed(4, 4, 105, 5*time.Millisecond, delta, 3) // left queued
	bus.ReconcileParticipantRoster(5, 5, nil)     // roster callback precedes any new keys
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if frame, err := bus.NextVideoFromWhatsApp(ctx); err != context.DeadlineExceeded || len(frame.Data) != 0 {
		t.Fatalf("picture survived roster change: %+v, %v", frame, err)
	}
}

func TestGroupVideoRoleTransitionDoesNotReuseFormerEncoderState(t *testing.T) {
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	bus.ReconcileParticipantRoster(4, 1, []voipbridge.ParticipantRosterDevice{{Device: "device", ParticipantID: "peer", PID: 17, HasPID: true}})
	bus.ReconcileParticipantEpoch(4, 4, true)
	now := time.Now()
	s := groupVideoSourceSelector{started: now}
	epoch := meowcaller.ParticipantMediaEpoch{RosterTransaction: 4, KeyTransaction: 4, Valid: true}
	full := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	idr := []byte{0, 0, 1, 101, 2}
	delta := []byte{0, 0, 1, 65, 1}
	requests := 0
	push := func(revision uint64, timestamp uint32, payload []byte, orientation int) {
		now = now.Add(time.Millisecond)
		s.forward(meowcaller.ParticipantVideoFrame{Epoch: epoch, ParticipantID: "peer", SSRC: 3, Timestamp: timestamp,
			RoleRevision: revision, ScreenShare: revision == 2, AccessUnit: payload, Orientation: orientation,
			RequestKeyframe: func() { requests++ }}, now, bus)
	}
	read := func() voipbridge.EncodedVideoFrame {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		f, err := bus.NextVideoFromWhatsApp(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	push(1, 100, full, 1)
	camera := read()
	push(1, 120, delta, 1) // buffered camera frame
	push(2, 5, idr, 2)     // changed role and RTP clock; no new SPS/PPS yet
	if requests == 0 {
		t.Error("screen encoder did not request fresh parameters")
	}
	push(1, 160, full, 1) // late completion from old camera role
	push(2, 10, full, 3)
	screen := read()
	if screen.Generation != camera.Generation+1 || screen.Orientation != 3 || screen.Timestamp <= camera.Timestamp {
		t.Fatalf("first screen picture reused camera state: %+v", screen)
	}
}

func TestDirectCameraRestartDoesNotReuseEncoderParameters(t *testing.T) {
	now := time.Now()
	selector := groupVideoSourceSelector{started: now}
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	gate := &directCameraCutover{}
	gate.attach(bus)
	headerIDR := []byte{0, 0, 1, 103, 1, 0, 0, 1, 104, 1, 0, 0, 1, 101, 1}
	idrOnly := []byte{0, 0, 1, 101, 1}
	requests := 0
	feed := func(au []byte, timeOffset time.Duration, stamp uint32) {
		selector.forward(meowcaller.ParticipantVideoFrame{ParticipantID: "peer", Timestamp: stamp, AccessUnit: au,
			RequestKeyframe: func() { requests++ }}, now.Add(timeOffset), bus)
	}
	feed(headerIDR, 0, 9000)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gate.stage(6)
	resume := gate.stage(1)
	feed(headerIDR, time.Millisecond, 9100) // start is not on the wire yet
	gate.startWritten(resume)
	feed(idrOnly, 2*time.Millisecond, 100) // same SSRC, new camera clock
	if selector.generation != first.Generation || requests != 1 {
		t.Fatal("IDR without fresh parameters reopened the camera")
	}
	feed(headerIDR, 3*time.Millisecond, 200)
	second, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || second.Generation != first.Generation+1 || second.Timestamp <= first.Timestamp {
		t.Fatalf("restart did not open a fresh generation: %+v, %v", second, err)
	}
}
