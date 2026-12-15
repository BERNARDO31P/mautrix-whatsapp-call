package workeripc

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

type boundedPublisherFixture struct {
	id     string
	accept func(context.Context, rtcwire.Message, func() bool) error
	closed atomic.Bool
}

func (p *boundedPublisherFixture) GhostIdentity() string { return p.id }
func (p *boundedPublisherFixture) Close() error          { p.closed.Store(true); return nil }
func (p *boundedPublisherFixture) HandleGroupFrame(ctx context.Context, m rtcwire.Message, ok func() bool) error {
	return p.accept(ctx, m, ok)
}

const testGroupEpoch = uint64(7)<<32 | 4

var testA = rtcwire.ParticipantBinding{ParticipantID: "A", Device: "device:A", GhostMXID: "@ghost-a:matrix.invalid"}
var testB = rtcwire.ParticipantBinding{ParticipantID: "B", Device: "device:B", GhostMXID: "@ghost-b:matrix.invalid"}

func groupProbe(kind string, src rtcwire.ParticipantBinding) rtcwire.Message {
	return rtcwire.Message{Type: kind, CallID: "call-group", Generation: testGroupEpoch, Group: true, ParticipantBindings: []rtcwire.ParticipantBinding{src}}
}

func participantAudioForTest(t *testing.T, z rtcwire.ParticipantBinding) rtcwire.Message {
	t.Helper()
	audio, e := rtcwire.EncodeParticipantPCM([]float32{0.1, -0.1, 0.04, 0.09})
	if e != nil {
		t.Fatal(e)
	}
	return rtcwire.Message{Type: "whatsapp_participant_audio", CallID: "call-group", Generation: testGroupEpoch, Group: true,
		ParticipantSource: &rtcwire.ParticipantSource{ParticipantID: z.ParticipantID, Device: z.Device, SSRC: 7, RTPClockRate: 16000, SampleRate: 16000}, Data: audio}
}

func groupFixture(t *testing.T, ctx context.Context, current func() bool, a, b GroupPublisher, keepControls ...bool) (*GroupPublicationRouter, rtcwire.Message) {
	t.Helper()
	proposal := rtcwire.Message{Type: "whatsapp_participant_roster", CallID: "call-group", Generation: testGroupEpoch, Group: true, ParticipantBindings: []rtcwire.ParticipantBinding{testA, testB}}
	r, e := NewGroupPublicationRouter(ctx, proposal, AdmittedGroupPublications{CallID: proposal.CallID, Generation: proposal.Generation,
		Bindings: []rtcwire.ParticipantBinding{testA, testB}, Current: current, retainControls: len(keepControls) == 1 && keepControls[0], Publishers: map[string]GroupPublisher{testA.GhostMXID: a, testB.GhostMXID: b}})
	if e != nil {
		t.Fatal(e)
	}
	var network bytes.Buffer
	if e = r.SendReady(ctx, rtcwire.NewPeer(&network, &network)); e != nil {
		t.Fatal(e)
	}
	ready, e := rtcwire.Read(&network)
	if e != nil || !rtcwire.MatchesParticipantReady(proposal, ready) {
		t.Fatal("ready did not echo exact existing provider roster")
	}
	return r, proposal
}

func TestGoGroupRouterIsolationReservesControlAndFencesSlowPublisherAfterMute(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	started := make(chan struct{})
	gate := make(chan struct{})
	oldBlocked := make(chan bool, 1)
	unmuted := make(chan struct{}, 1)
	audioAfter := make(chan bool, 1)
	var first atomic.Bool
	a := &boundedPublisherFixture{id: testA.GhostMXID, accept: func(ctx context.Context, m rtcwire.Message, current func() bool) error {
		if m.Type == "whatsapp_participant_state" {
			if m.State == 2 {
				unmuted <- struct{}{}
			}
			return nil
		}
		if first.CompareAndSwap(false, true) {
			close(started)
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
			oldBlocked <- !current()
		} else {
			audioAfter <- m.ParticipantSource.Discontinuity
		}
		return nil
	}}
	sibling := make(chan bool, 1)
	b := &boundedPublisherFixture{id: testB.GhostMXID, accept: func(_ context.Context, m rtcwire.Message, current func() bool) error {
		sibling <- current() && !m.ParticipantSource.Discontinuity
		return nil
	}}
	r, p := groupFixture(t, ctx, func() bool { return true }, a, b)
	defer r.Close()
	if kind, e := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation, true)); e != nil || kind != GroupOpened {
		t.Fatal("approved ready did not open its exact epoch")
	}
	if kind, e := r.Dispatch(participantAudioForTest(t, testA)); e != nil || kind != GroupConsumed {
		t.Fatal("first audio not routed")
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first publisher never started")
	}
	dropped := false
	for n := 0; n < 25; n++ {
		status, e := r.Dispatch(participantAudioForTest(t, testA))
		if e != nil {
			t.Fatal(e)
		}
		dropped = dropped || status == GroupDropped
	}
	if !dropped {
		t.Fatal("media did not stop at the control reserve")
	}
	m := groupProbe("whatsapp_participant_state", testA)
	m.State = 1
	if got, e := r.Dispatch(m); e != nil || got != GroupConsumed {
		t.Fatal("mute was blocked behind overfull media")
	}
	if got, e := r.Dispatch(participantAudioForTest(t, testA)); e != nil || got != GroupDropped {
		t.Fatal("provider mute did not immediately block additional media")
	}
	if _, e := r.Dispatch(participantAudioForTest(t, testB)); e != nil {
		t.Fatal(e)
	}
	select {
	case good := <-sibling:
		if !good {
			t.Fatal("dropping A's media contaminated the independent B stream")
		}
	case <-ctx.Done():
		t.Fatal("slow publisher A blocked B")
	}
	close(gate)
	select {
	case fenced := <-oldBlocked:
		if !fenced {
			t.Fatal("already queued media remained sendable after mute")
		}
	case <-ctx.Done():
		t.Fatal("slow publisher did not settle")
	}
	m.State = 2
	if _, e := r.Dispatch(m); e != nil {
		t.Fatal(e)
	}
	select {
	case <-unmuted:
	case <-ctx.Done():
		t.Fatal("unmute not observed")
	}
	if _, e := r.Dispatch(participantAudioForTest(t, testA)); e != nil {
		t.Fatal(e)
	}
	select {
	case discontinuous := <-audioAfter:
		if !discontinuous {
			t.Fatal("dropped samples were spliced into the replacement codec stream")
		}
	case <-ctx.Done():
		t.Fatal("replacement audio wasn't routed")
	}
	if phase, e := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation, false)); e != nil || phase != GroupRetired {
		t.Fatal("exact retirement did not immediately stop publications")
	}
	if e := r.Close(); e != nil || !a.closed.Load() || !b.closed.Load() || r.bytes.Load() != 0 {
		t.Fatalf("retirement did not settle publisher handles and media budget: %v", e)
	}
}

func TestGoGroupRouterRejectsReplacementEpochAndPreservesScreenOnCameraOff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	observed := make(chan rtcwire.Message, 8)
	makeSink := func(g string) *boundedPublisherFixture {
		return &boundedPublisherFixture{id: g, accept: func(_ context.Context, m rtcwire.Message, ok func() bool) error {
			if ok() {
				observed <- m
			}
			return nil
		}}
	}
	a, b := makeSink(testA.GhostMXID), makeSink(testB.GhostMXID)
	r, p := groupFixture(t, ctx, func() bool { return true }, a, b)
	defer r.Close()
	if _, e := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation, true)); e != nil {
		t.Fatal(e)
	}
	m := groupProbe("whatsapp_participant_state", testA)
	m.State, m.Timestamp = 5, 22
	if _, e := r.Dispatch(m); e != nil {
		t.Fatal(e)
	}
	camera := m
	camera.State, camera.Timestamp = 3, 0
	if _, e := r.Dispatch(camera); e != nil {
		t.Fatal(e)
	}
	frame := rtcwire.Message{Type: "whatsapp_participant_video", CallID: p.CallID, Generation: p.Generation, Group: true, Data: []byte{0, 0, 0, 1, 0x65, 0x18},
		ParticipantSource: &rtcwire.ParticipantSource{ParticipantID: testA.ParticipantID, Device: testA.Device, SSRC: 14, RTPClockRate: 90000, ScreenShare: true, RoleRevision: 22}}
	if got, e := r.Dispatch(frame); e != nil || got != GroupConsumed {
		t.Fatal("camera off erroneously withdrew the screen stream")
	}
	frame.ParticipantSource.RoleRevision--
	if got, e := r.Dispatch(frame); e != nil || got != GroupDropped {
		t.Fatal("superseded role frame accepted")
	}
	for i := 0; i < 3; i++ {
		select {
		case v := <-observed:
			if i == 2 && (v.Type != "whatsapp_participant_video" || v.ParticipantSource.RoleRevision != 22) {
				t.Fatal("publisher did not preserve ordered controls and current screen role")
			}
		case <-ctx.Done():
			t.Fatal("publisher stopped before valid screen picture")
		}
	}
	if _, e := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation+1, true)); !errors.Is(e, ErrGroupPublication) || r.live() {
		t.Fatal("new provider epoch inherited previous independent ghost publications")
	}
}

func TestGroupTransportCutoverDropsOldAndGapPacketsWithoutTouchingSibling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	started, finish := make(chan func() bool, 1), make(chan struct{})
	old := &boundedPublisherFixture{id: testA.GhostMXID, accept: func(ctx context.Context, m rtcwire.Message, ok func() bool) error {
		started <- ok
		select {
		case <-finish:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	slot := newGroupTransportPublisher(old)
	sibling := make(chan bool, 1)
	b := &boundedPublisherFixture{id: testB.GhostMXID, accept: func(_ context.Context, m rtcwire.Message, ok func() bool) error {
		sibling <- ok() && !m.ParticipantSource.Discontinuity
		return nil
	}}
	var authority atomic.Bool
	authority.Store(true)
	r, p := groupFixture(t, ctx, authority.Load, slot, b)
	defer r.Close()
	if _, e := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation, true)); e != nil {
		t.Fatal(e)
	}
	send := func(binding rtcwire.ParticipantBinding, stamp uint32, want GroupRouteResult) {
		t.Helper()
		m := participantAudioForTest(t, binding)
		m.Timestamp = uint64(stamp)
		if kind, e := r.Dispatch(m); e != nil || kind != want {
			t.Fatalf("packet %d: %v %v", stamp, kind, e)
		}
	}
	send(testA, 1, GroupConsumed)
	var oldGuard func() bool
	select {
	case oldGuard = <-started:
	case <-ctx.Done():
		t.Fatal("old codec did not begin")
	}
	send(testA, 2, GroupConsumed)
	exact := slot.current.Load()
	gap, err := slot.suspend(exact)
	if err != nil || oldGuard() || !old.closed.Load() {
		t.Fatal("suspension kept the retired physical publisher live")
	}
	send(testA, 3, GroupDropped)
	send(testB, 4, GroupConsumed)
	select {
	case ok := <-sibling:
		if !ok {
			t.Fatal("healthy sibling was suspended too")
		}
	case <-ctx.Done():
		t.Fatal("sibling stalled during the gap")
	}
	newFrames := make(chan rtcwire.Message, 1)
	fresh := &boundedPublisherFixture{id: testA.GhostMXID, accept: func(ctx context.Context, m rtcwire.Message, ok func() bool) error {
		if ok() {
			newFrames <- m
		}
		return nil
	}}
	if slot.restore(gap, b, authority.Load) || slot.restore(gap, fresh, func() bool { return false }) {
		t.Fatal("replacement bypassed exact ghost or current admission")
	}
	if !slot.restore(gap, fresh, authority.Load) || slot.restore(gap, fresh, authority.Load) || oldGuard() {
		t.Fatal("a gap authority was reusable, or the old writer revived")
	}
	send(testA, 5, GroupConsumed)
	close(finish)
	select {
	case src := <-newFrames:
		if src.Timestamp != 5 || !src.ParticipantSource.Discontinuity {
			t.Fatalf("replacement processed old data or hid the gap: %+v", src)
		}
	case <-ctx.Done():
		t.Fatal("fresh generation never processed new media")
	}
}

func TestGroupTransportGapCannotSwallowMute(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	old := &boundedPublisherFixture{id: testA.GhostMXID}
	slot := newGroupTransportPublisher(old)
	r, p := groupFixture(t, ctx, func() bool { return true }, slot, &boundedPublisherFixture{id: testB.GhostMXID})
	defer r.Close()
	if _, e := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation, true)); e != nil {
		t.Fatal(e)
	}
	if _, err := slot.suspend(slot.current.Load()); err != nil {
		t.Fatal(err)
	}
	m := groupProbe("whatsapp_participant_state", testA)
	m.State = 1
	if result, err := r.Dispatch(m); result != GroupRetired || !errors.Is(err, ErrGroupPublication) {
		t.Fatalf("a gap silently swallowed mute: %v %v", result, err)
	}
}

func TestGroupRecoveryOpenRequiresExactProviderEpoch(t *testing.T) {
	for _, valid := range []bool{false, true} {
		makePublisher := func(id string) GroupPublisher { return &boundedPublisherFixture{id: id} }
		r, p := groupFixture(t, context.Background(), func() bool { return true }, makePublisher(testA.GhostMXID), makePublisher(testB.GhostMXID))
		opened := make(chan struct{})
		r.opened = func() { close(opened) }
		select {
		case <-opened:
			t.Error("local READY armed group recovery")
		default:
		}
		if !valid {
			p.Generation++
		}
		code, err := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation, true))
		select {
		case <-opened:
			if !valid || err != nil || code != GroupOpened {
				t.Error("unverified provider epoch opened recovery")
			}
		default:
			if valid || err == nil {
				t.Error("expected only exact provider confirmation to open recovery")
			}
		}
		_ = r.Close()
	}
}

func TestGroupPublisherSuspensionCannotOvertakeOrderedControl(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	started, release, drained := make(chan struct{}), make(chan struct{}), make(chan struct{})
	a := &boundedPublisherFixture{id: testA.GhostMXID, accept: func(ctx context.Context, m rtcwire.Message, _ func() bool) error {
		if m.Type == "whatsapp_participant_state" {
			close(started)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			}
		}
		close(drained)
		return nil
	}}
	slot := newGroupTransportPublisher(a)
	r, p := groupFixture(t, ctx, func() bool { return true }, slot, &boundedPublisherFixture{id: testB.GhostMXID})
	defer r.Close()
	if result, e := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation, true)); e != nil || result != GroupOpened {
		t.Fatal(result, e)
	}
	control := groupProbe("whatsapp_participant_state", testA)
	control.State = 2
	if _, e := r.Dispatch(control); e != nil {
		t.Fatal(e)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	before := slot.current.Load()
	if _, e := slot.suspend(before); e == nil || slot.current.Load() != before {
		t.Fatal("replacement overtook an in-flight control")
	}
	close(release)
	if _, e := r.Dispatch(participantAudioForTest(t, testA)); e != nil {
		t.Fatal(e)
	}
	select {
	case <-drained:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, e := slot.suspend(before); e != nil || before.enqueueControl() {
		t.Fatal("settled controls did not permit a fenced generation change", e)
	}
}
