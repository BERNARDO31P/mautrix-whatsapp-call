package workeripc

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestGroupWireRetriesUnavailableBeforeOfferAndForbidsFallbackAfterOpening(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	_ = right.SetReadDeadline(time.Now().Add(time.Second))
	in := make(chan rtcwire.Message, 8)
	proposal := groupProbe("whatsapp_participant_roster", testA)
	var cut, closed atomic.Int32
	sink := &boundedPublisherFixture{id: testA.GhostMXID, accept: func(context.Context, rtcwire.Message, func() bool) error { return nil }}
	operator := GroupWireOperator{CallID: proposal.CallID, Current: func() bool { return true }, NewTransition: func(ctx context.Context) (*GroupTransition, error) {
		return NewGroupTransition(ctx, proposal.CallID, GroupTransitionHooks{
			Current:          func() bool { return true },
			Preflight:        func(context.Context, rtcwire.Message) (any, error) { return nil, nil },
			QuiesceAggregate: func(context.Context) error { cut.Add(1); return nil },
			Join: func(context.Context, context.Context, rtcwire.Message, any) (AdmittedGroupPublications, func() error, error) {
				return AdmittedGroupPublications{CallID: proposal.CallID, Generation: proposal.Generation,
					Bindings: []rtcwire.ParticipantBinding{testA}, Publishers: map[string]GroupPublisher{testA.GhostMXID: sink},
					Current: func() bool { return true }}, func() error { closed.Add(1); return nil }, nil
			},
		})
	}}
	done := make(chan error, 1)
	go func() {
		done <- operator.run(ctx, rtcwire.NewPeer(left, left), in, groupTimings{time.Millisecond, time.Millisecond, time.Second, 3})
	}()
	checkRequest := func() {
		m, e := rtcwire.Read(right)
		if e != nil || !rtcwire.IsParticipantRequest(m, proposal.CallID) {
			t.Fatal(m.Type, e)
		}
	}
	checkRequest()
	in <- rtcwire.Message{CallID: proposal.CallID, Type: "whatsapp_participant_unavailable", Group: true}
	checkRequest()
	if cut.Load() != 0 {
		t.Fatal("retry retired supported aggregate media")
	}
	in <- proposal
	m, e := rtcwire.Read(right)
	if e != nil || !rtcwire.MatchesParticipantReady(proposal, m) || cut.Load() != 1 {
		t.Fatal(m.Type, e)
	}
	in <- rtcwire.ParticipantEpochFrame(proposal.CallID, proposal.Generation, true)
	in <- rtcwire.Message{CallID: proposal.CallID, Type: "whatsapp_participant_unavailable", Group: true}
	if e = <-done; !errors.Is(e, ErrGatewayProtocol) || closed.Load() != 1 || !sink.closed.Load() {
		t.Fatal("late unavailable signal reopened aggregate or leaked scoped publishers", e)
	}
}

func TestGroupWireRequestsANewerEpochOnlyAfterExactRetirementWitness(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	_ = right.SetReadDeadline(time.Now().Add(3 * time.Second))
	in := make(chan rtcwire.Message, 4)
	proposal := groupProbe("whatsapp_participant_roster", testA)
	next := proposal
	next.Generation = 8<<32 | 5
	next.ParticipantBindings = []rtcwire.ParticipantBinding{testA, testB}
	departed := make(chan struct{})
	closed := make(chan struct{})
	var releases, attempts atomic.Int32
	operator := GroupWireOperator{CallID: proposal.CallID, Current: func() bool { return true }, NewTransition: func(ctx context.Context) (*GroupTransition, error) {
		n := attempts.Add(1)
		return NewGroupTransition(ctx, proposal.CallID, GroupTransitionHooks{
			Current:          func() bool { return true },
			Preflight:        func(context.Context, rtcwire.Message) (any, error) { return nil, nil },
			QuiesceAggregate: func(context.Context) error { return nil },
			Join: func(_ context.Context, _ context.Context, got rtcwire.Message, _ any) (AdmittedGroupPublications, func() error, error) {
				sinks := make(map[string]GroupPublisher, len(got.ParticipantBindings))
				for _, b := range got.ParticipantBindings {
					sinks[b.GhostMXID] = &boundedPublisherFixture{id: b.GhostMXID, accept: func(context.Context, rtcwire.Message, func() bool) error { return nil }}
				}
				return AdmittedGroupPublications{CallID: got.CallID, Generation: got.Generation, Bindings: got.ParticipantBindings,
						Publishers: sinks, Current: func() bool { return true }},
					func() error {
						releases.Add(1)
						if n == 1 {
							close(closed)
						}
						return nil
					}, nil
			},
			BeginRetirement: func() (func(context.Context) error, error) {
				return func(ctx context.Context) error {
					select {
					case <-departed:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}, nil
			},
		})
	}}
	done := make(chan error, 1)
	go func() {
		done <- operator.run(ctx, rtcwire.NewPeer(left, left), in, groupTimings{time.Millisecond, time.Millisecond, time.Second, 3})
	}()
	expectRequest := func() {
		t.Helper()
		msg, e := rtcwire.Read(right)
		if e != nil || !rtcwire.IsParticipantRequest(msg, proposal.CallID) {
			t.Fatalf("did not request exact group: %s %v", msg.Type, e)
		}
	}
	expectReady := func(p rtcwire.Message) {
		t.Helper()
		msg, e := rtcwire.Read(right)
		if e != nil || !rtcwire.MatchesParticipantReady(p, msg) {
			t.Fatalf("did not accept exact proposal: %s %v", msg.Type, e)
		}
	}
	expectRequest()
	in <- proposal
	expectReady(proposal)
	in <- rtcwire.ParticipantEpochFrame(proposal.CallID, proposal.Generation, true)
	in <- rtcwire.ParticipantEpochFrame(proposal.CallID, proposal.Generation, false)
	<-closed
	if e := right.SetReadDeadline(time.Now().Add(25 * time.Millisecond)); e != nil {
		t.Fatal(e)
	}
	if _, e := rtcwire.Read(right); e == nil {
		t.Fatal("requested a new epoch before original pair was independently seen")
	}
	if e := right.SetReadDeadline(time.Now().Add(time.Second)); e != nil {
		t.Fatal(e)
	}
	close(departed)
	expectRequest()
	in <- next
	expectReady(next)
	in <- rtcwire.ParticipantEpochFrame(next.CallID, next.Generation, true)
	in <- rtcwire.ParticipantEpochFrame(next.CallID, proposal.Generation, false)
	if e := <-done; !errors.Is(e, ErrIndependentGroupTransition) || releases.Load() != 2 {
		t.Fatal("stale provider barrier did not fail closed on the newer epoch:", e)
	}
}
