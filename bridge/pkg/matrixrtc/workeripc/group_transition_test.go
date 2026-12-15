package workeripc

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestGoGroupTransitionDeclinesOnlyBeforeAggregateQuiesces(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	proposal := groupProbe("whatsapp_participant_roster", testA)
	for _, unsupported := range []bool{true, false} {
		t.Run(map[bool]string{true: "unsupported-before-switch", false: "failure-after-quiesce"}[unsupported], func(t *testing.T) {
			stopped, joined, released := false, false, false
			g, e := NewGroupTransition(ctx, proposal.CallID, GroupTransitionHooks{
				Current: func() bool { return true },
				Preflight: func(context.Context, rtcwire.Message) (any, error) {
					if unsupported {
						return nil, ErrIndependentGroupUnavailable
					}
					return "exact-preflight", nil
				},
				QuiesceAggregate: func(context.Context) error { stopped = true; return nil },
				Join: func(_ context.Context, _ context.Context, _ rtcwire.Message, ticket any) (AdmittedGroupPublications, func() error, error) {
					if !stopped || ticket != "exact-preflight" {
						t.Fatal("child join raced aggregate media")
					}
					joined = true
					return AdmittedGroupPublications{}, func() error { released = true; return nil }, errors.New("synthetic child join failed")
				},
			})
			if e != nil {
				t.Fatal(e)
			}
			defer g.Close()
			var output bytes.Buffer
			wire := rtcwire.NewPeer(&output, &output)
			if e = g.Request(ctx, wire); e != nil {
				t.Fatal(e)
			}
			req, e := rtcwire.Read(&output)
			if e != nil || !rtcwire.IsParticipantRequest(req, proposal.CallID) {
				t.Fatal("missing exact existing wire roster request")
			}
			done, e := g.Offer(ctx, wire, proposal)
			if done {
				t.Fatal("errors or decline were treated as a live switch")
			}
			if unsupported {
				reply, x := rtcwire.Read(&output)
				if e != nil || x != nil || !rtcwire.MatchesParticipantDecline(proposal, reply) || joined || stopped || released {
					t.Fatal("unsupported preflight touched the aggregate or admitted roster")
				}
			} else if !errors.Is(e, ErrIndependentGroupTransition) || !stopped || !joined || !released || output.Len() != 0 {
				t.Fatal("failed switch leaked partial child owners or restored fallback by pretending it never joined")
			}
		})
	}
}

func TestGoGroupTransitionRetiresPublishersBeforeChildMemberships(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	proposal := groupProbe("whatsapp_participant_roster", testA)
	sink := &boundedPublisherFixture{id: testA.GhostMXID, accept: func(context.Context, rtcwire.Message, func() bool) error { return nil }}
	var stopped, released bool
	g, e := NewGroupTransition(ctx, proposal.CallID, GroupTransitionHooks{
		Current:          func() bool { return true },
		Preflight:        func(context.Context, rtcwire.Message) (any, error) { return nil, nil },
		QuiesceAggregate: func(context.Context) error { stopped = true; return nil },
		Join: func(context.Context, context.Context, rtcwire.Message, any) (AdmittedGroupPublications, func() error, error) {
			if !stopped {
				t.Fatal("aggregate was never quiesced")
			}
			return AdmittedGroupPublications{CallID: proposal.CallID, Generation: proposal.Generation,
				Bindings: []rtcwire.ParticipantBinding{testA}, Publishers: map[string]GroupPublisher{testA.GhostMXID: sink},
				Current: func() bool { return true },
			}, func() error {
				if !sink.closed.Load() {
					t.Fatal("child membership left while its publisher still owned media")
				}
				released = true
				return nil
			}, nil
		},
	})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	var output bytes.Buffer
	wire := rtcwire.NewPeer(&output, &output)
	if e = g.Request(ctx, wire); e != nil {
		t.Fatal(e)
	}
	if _, e = rtcwire.Read(&output); e != nil {
		t.Fatal(e)
	}
	if done, e := g.Offer(ctx, wire, proposal); !done || e != nil {
		t.Fatalf("switch not completed after current exact child proof: %v", e)
	}
	reply, e := rtcwire.Read(&output)
	if e != nil || !rtcwire.MatchesParticipantReady(proposal, reply) {
		t.Fatal("ready did not echo proposal")
	}
	if result, e := g.Dispatch(rtcwire.ParticipantEpochFrame(proposal.CallID, proposal.Generation, true)); e != nil || result != GroupOpened {
		t.Fatal("post-ready open did not activate independent media")
	}
	if result, e := g.Dispatch(rtcwire.ParticipantEpochFrame(proposal.CallID, proposal.Generation, false)); e != nil || result != GroupRetired || !released {
		t.Fatal("exact retirement did not settle child memberships")
	}
	if _, e = g.Dispatch(participantAudioForTest(t, testA)); !errors.Is(e, ErrIndependentGroupTransition) {
		t.Fatal("cancelled child still accepted media")
	}
}
