//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestGroupChildRotationJoinsBeforeReplacement(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	retired, started, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- watchGroupChildTransport(ctx, retired, func(work context.Context) error {
			close(started)
			<-work.Done()
			close(cancelled)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return work.Err()
		})
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(retired)
	select {
	case <-cancelled:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-result:
		t.Fatal("recovery advanced while the old sender rotation could still emit")
	default:
	}
	close(release)
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

type rejoiningMic struct {
	output chan bool
}

func (p rejoiningMic) Close() error { return nil }

func (p rejoiningMic) Push(_ context.Context, frame rtcwire.Message, guard func() bool) error {
	if !guard() {
		return ErrGroupPublication
	}
	p.output <- frame.ParticipantSource.Discontinuity
	return nil
}

// Drive the actual replacement transaction under the actual asynchronous
// group router, with only the new SFU transport/key issuance faked.
func TestIndependentGroupSlotRejoinUnderGatewayTraffic(t *testing.T) {
	for _, outcome := range []string{"replacement", "withdrawn", "gap control"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			var approved, oldPhysical atomic.Bool
			approved.Store(true)
			oldPhysical.Store(true)
			receiving, sibling := make(chan bool, 2), make(chan bool, 2)
			newPub := func(current func() bool) *ghostPublisher {
				pub, err := newGhostPublisher(ctx, ghostPublisherConfig{CallID: "call-group", Ghost: testA.GhostMXID,
					Generation: testGroupEpoch, Sources: []rtcwire.ParticipantBinding{testA}, Current: current},
					ghostPublisherFactories{
						audio:   func(ghostAudioSpec) (groupMic, error) { return rejoiningMic{receiving}, nil },
						video:   func(ghostVideoSpec) (groupCamera, error) { return nil, ErrGroupPublication },
						mute:    func(check func() bool) (io.Closer, error) { return &muteProbe{current: check}, nil },
						request: func(context.Context, rtcwire.Message, func() bool) error { return nil },
					})
				if err != nil {
					t.Fatal(err)
				}
				return pub
			}
			old := newPub(oldPhysical.Load)
			slot := newGroupTransportPublisherGuarded(old, oldPhysical.Load)
			other := &boundedPublisherFixture{id: testB.GhostMXID, accept: func(_ context.Context, _ rtcwire.Message, ok func() bool) error {
				sibling <- ok()
				return nil
			}}
			r, p := groupFixture(t, ctx, approved.Load, slot, other)
			defer r.Close()
			a := &groupChildAuthority{current: func() bool { return approved.Load() && r.live() }, ready: approved.Load}
			var repairing atomic.Pointer[groupChildAuthority]
			if _, e := replaceGroupPublication(ctx, old, slot, a, &repairing, func(context.Context) (*ghostPublisher, func() bool, error) {
				t.Fatal("rejoined before authorized provider open")
				return nil, nil, nil
			}); e == nil {
				t.Fatal("pre-open transaction accepted")
			}
			if state, e := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation, true)); e != nil || state != GroupOpened {
				t.Fatal(state, e)
			}
			_, _ = r.Dispatch(participantAudioForTest(t, testA))
			select {
			case <-receiving:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			oldPhysical.Store(false)
			inside, letReturn := make(chan struct{}), make(chan struct{})
			out := make(chan error, 1)
			candidate := newPub(approved.Load)
			defer candidate.Close()
			go func() {
				_, e := replaceGroupPublication(ctx, old, slot, a, &repairing, func(job context.Context) (*ghostPublisher, func() bool, error) {
					close(inside)
					select {
					case <-letReturn:
					case <-job.Done():
						return nil, nil, job.Err()
					}
					return candidate, approved.Load, nil
				})
				out <- e
			}()
			select {
			case <-inside:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if _, e := replaceGroupPublication(ctx, old, slot, a, &repairing, nil); e == nil {
				t.Fatal("second recovering leg crossed the same transaction")
			}
			if state, e := r.Dispatch(participantAudioForTest(t, testA)); e != nil || state != GroupDropped {
				t.Fatal(state, e)
			}
			if _, e := r.Dispatch(participantAudioForTest(t, testB)); e != nil {
				t.Fatal(e)
			}
			select {
			case alive := <-sibling:
				if !alive {
					t.Fatal("healthy sibling was fenced by the wrong transport")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if outcome == "withdrawn" {
				approved.Store(false)
			}
			if outcome == "gap control" {
				m := groupProbe("whatsapp_participant_state", testA)
				m.State = 1
				if _, e := r.Dispatch(m); e == nil {
					t.Fatal("ordered gap control silently lost")
				}
			}
			close(letReturn)
			select {
			case err := <-out:
				if (err == nil) != (outcome == "replacement") {
					t.Fatal(outcome, err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if outcome != "replacement" {
				if !candidate.closed.Load() {
					t.Fatal("unapproved replacement leaked")
				}
				return
			}
			if state, e := r.Dispatch(participantAudioForTest(t, testA)); e != nil || state != GroupConsumed {
				t.Fatal(state, e)
			}
			select {
			case fresh := <-receiving:
				if !fresh {
					t.Fatal("replacement reused old media continuity")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func TestGroupRecoveryBoundsConcurrentChildAttemptsAndCleansUpWaiters(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	slots := make(chan struct{}, groupRecoveryConcurrency)
	var active []func()
	for range groupRecoveryConcurrency {
		release, err := acquireGroupRecovery(ctx, slots)
		if err != nil {
			t.Fatal(err)
		}
		active = append(active, release)
	}
	expiring, end := context.WithTimeout(ctx, 15*time.Millisecond)
	defer end()
	if release, err := acquireGroupRecovery(expiring, slots); !errors.Is(err, context.DeadlineExceeded) || release != nil ||
		len(slots) != groupRecoveryConcurrency {
		t.Fatal("additional child dial bypassed the bounded queue", err)
	}
	active[0]()
	more, err := acquireGroupRecovery(ctx, slots)
	if err != nil || len(slots) != groupRecoveryConcurrency {
		t.Fatal("cancelled child did not release capacity", err)
	}
	more()
	for _, release := range active[1:] {
		release()
	}
	if len(slots) != 0 {
		t.Fatal("group recovery left capacity outstanding")
	}
}

func TestIndependentGroupChildrenReplaceDistinctSlotsDuringOneOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	type participant struct {
		source    rtcwire.ParticipantBinding
		frames    chan bool
		slot      *groupTransportPublisher
		old, next *ghostPublisher
		physical  atomic.Bool
	}
	makeGhost := func(source rtcwire.ParticipantBinding) *participant {
		p := &participant{source: source, frames: make(chan bool, 2)}
		p.physical.Store(true)
		makePublisher := func(ok func() bool) *ghostPublisher {
			s, e := newGhostPublisher(ctx, ghostPublisherConfig{CallID: "call-group", Ghost: source.GhostMXID,
				Generation: testGroupEpoch, Sources: []rtcwire.ParticipantBinding{source}, Current: ok}, ghostPublisherFactories{
				audio:   func(ghostAudioSpec) (groupMic, error) { return rejoiningMic{p.frames}, nil },
				video:   func(ghostVideoSpec) (groupCamera, error) { return nil, ErrGroupPublication },
				mute:    func(check func() bool) (io.Closer, error) { return &muteProbe{current: check}, nil },
				request: func(context.Context, rtcwire.Message, func() bool) error { return nil },
			})
			if e != nil {
				t.Fatal(e)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		}
		p.old, p.next = makePublisher(p.physical.Load), makePublisher(func() bool { return true })
		p.slot = newGroupTransportPublisherGuarded(p.old, p.physical.Load)
		return p
	}
	a, b := makeGhost(testA), makeGhost(testB)
	r, proposal := groupFixture(t, ctx, func() bool { return true }, a.slot, b.slot)
	defer r.Close()
	if status, err := r.Dispatch(rtcwire.ParticipantEpochFrame(proposal.CallID, proposal.Generation, true)); err != nil || status != GroupOpened {
		t.Fatal(status, err)
	}
	started, release, finished := make(chan string, 2), make(chan struct{}), make(chan error, 2)
	for _, p := range []*participant{a, b} {
		p.physical.Store(false)
		go func() {
			g := &groupChildAuthority{current: r.live, ready: r.live}
			var transaction atomic.Pointer[groupChildAuthority]
			_, err := replaceGroupPublication(ctx, p.old, p.slot, g, &transaction, func(job context.Context) (*ghostPublisher, func() bool, error) {
				started <- p.source.GhostMXID
				select {
				case <-release:
					return p.next, r.live, nil
				case <-job.Done():
					return nil, nil, job.Err()
				}
			})
			finished <- err
		}()
	}
	seen := make(map[string]bool)
	for range 2 {
		select {
		case ghost := <-started:
			seen[ghost] = true
		case <-ctx.Done():
			t.Fatal("both separately admitted children did not begin recovery")
		}
	}
	for _, p := range []*participant{a, b} {
		if status, e := r.Dispatch(participantAudioForTest(t, p.source)); !seen[p.source.GhostMXID] || status != GroupDropped || e != nil {
			t.Fatal("old stream remained deliverable", status, e)
		}
	}
	close(release)
	for range 2 {
		if e := <-finished; e != nil {
			t.Fatal(e)
		}
	}
	for _, p := range []*participant{a, b} {
		if status, e := r.Dispatch(participantAudioForTest(t, p.source)); status != GroupConsumed || e != nil {
			t.Fatal("fresh publisher did not receive its own source", status, e)
		}
		select {
		case start := <-p.frames:
			if !start {
				t.Fatal("new generation inherited prior audio continuity")
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestProfiledGroupRecoveryKeepsOrderedControlsDuringTransportGap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	frames := make(chan bool, 2)
	muted := make(chan struct{}, 2)
	makePublisher := func(ok func() bool) *ghostPublisher {
		pub, err := newGhostPublisher(ctx, ghostPublisherConfig{CallID: "call-group", Ghost: testA.GhostMXID,
			Generation: testGroupEpoch, Sources: []rtcwire.ParticipantBinding{testA}, Current: ok}, ghostPublisherFactories{
			audio: func(ghostAudioSpec) (groupMic, error) { return rejoiningMic{frames}, nil },
			video: func(ghostVideoSpec) (groupCamera, error) { return nil, ErrGroupPublication },
			mute: func(check func() bool) (io.Closer, error) {
				muted <- struct{}{}
				return &muteProbe{current: check}, nil
			},
			request: func(context.Context, rtcwire.Message, func() bool) error { return nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pub.Close() })
		return pub
	}
	var oldLive atomic.Bool
	oldLive.Store(true)
	old, next := makePublisher(oldLive.Load), makePublisher(func() bool { return true })
	slot := newGroupTransportPublisherGuarded(old, oldLive.Load)
	other := &boundedPublisherFixture{id: testB.GhostMXID, accept: func(context.Context, rtcwire.Message, func() bool) error { return nil }}
	r, p := groupFixture(t, ctx, func() bool { return true }, slot, other, true)
	defer r.Close()
	if _, e := r.Dispatch(rtcwire.ParticipantEpochFrame(p.CallID, p.Generation, true)); e != nil {
		t.Fatal(e)
	}
	oldLive.Store(false)
	inside, resume, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		guard := &groupChildAuthority{current: r.live, ready: r.live}
		var transaction atomic.Pointer[groupChildAuthority]
		_, err := replaceGroupPublication(ctx, old, slot, guard, &transaction, func(job context.Context) (*ghostPublisher, func() bool, error) {
			close(inside)
			select {
			case <-resume:
				return next, r.live, nil
			case <-job.Done():
				return nil, nil, job.Err()
			}
		})
		done <- err
	}()
	select {
	case <-inside:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, v := range []struct {
		state    int
		revision uint64
	}{{2, 0}, {1, 0}, {3, 0}, {5, 9}} {
		c := groupProbe("whatsapp_participant_state", testA)
		c.State, c.Timestamp = v.state, v.revision
		if status, e := r.Dispatch(c); status != GroupConsumed || e != nil {
			t.Fatal("ordered control was not retained while no physical publisher was active", status, e)
		}
	}
	oldRole := groupProbe("whatsapp_participant_state", testA)
	oldRole.State, oldRole.Timestamp = 6, 8
	if status, e := r.Dispatch(oldRole); status != GroupDropped || e != nil {
		t.Fatal("older role revision was accepted", status, e)
	}
	if status, e := r.Dispatch(participantAudioForTest(t, testA)); status != GroupDropped || e != nil {
		t.Fatal("media was buffered while the participant was muted and disconnected", status, e)
	}
	close(resume)
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	state := next.source[groupSourceID{testA.ParticipantID, testA.Device}]
	if !state.micKnown || !state.muted || !state.cameraOff || !state.screen || state.role != 9 ||
		state.headerSSRC != 0 || len(frames) != 0 || len(muted) != 1 {
		t.Fatal("replacement lost ordered provider state or replayed stale media")
	}
	unmute := groupProbe("whatsapp_participant_state", testA)
	unmute.State = 2
	if _, e := r.Dispatch(unmute); e != nil {
		t.Fatal(e)
	}
	if _, e := r.Dispatch(participantAudioForTest(t, testA)); e != nil {
		t.Fatal(e)
	}
	select {
	case fresh := <-frames:
		if !fresh {
			t.Fatal("post-reconnect audio incorrectly continued the retired physical generation")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
