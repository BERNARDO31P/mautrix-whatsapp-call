package workeripc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

var ErrIndependentGroupUnavailable = errors.New("independent group publication is unavailable before switching")
var ErrIndependentGroupTransition = errors.New("independent group publication handover could not be completed safely")

// GroupTransitionHooks are supplied by the independently verified call
// owner. Preflight must only validate existing identities and proposal
// permissions, not start joining any child. Join must transfer an exact
// ready-to-publish roster and bounded cleanup for all partially created
// Matrix child memberships even when it fails.
type GroupTransitionHooks struct {
	Current          func() bool
	Preflight        func(context.Context, rtcwire.Message) (any, error)
	QuiesceAggregate func(context.Context) error
	Join             func(task, lifetime context.Context, proposal rtcwire.Message, preflight any) (AdmittedGroupPublications, func() error, error)
	AfterReady       func(context.Context, *rtcwire.Peer) error
	// BeginRetirement runs only for an exact checked provider barrier,
	// before the children are closed. It supplies a separate no-media
	// observer for the original pair, not permission to republish.
	BeginRetirement func() (func(context.Context) error, error)
}

type GroupTransition struct {
	lifetime        context.Context
	cancel          context.CancelFunc
	callID          string
	hooks           GroupTransitionHooks
	mu              sync.Mutex
	requested       bool
	attempted       bool
	forbidDecline   bool
	awaitRetirement func(context.Context) error
	closed          atomic.Bool
	router          *GroupPublicationRouter
	release         func() error
}

func NewGroupTransition(ctx context.Context, callID string, h GroupTransitionHooks) (*GroupTransition, error) {
	if ctx == nil || ctx.Err() != nil || callID == "" || len(callID) > 256 || h.Current == nil || !h.Current() ||
		h.Preflight == nil || h.QuiesceAggregate == nil || h.Join == nil {
		return nil, ErrIndependentGroupTransition
	}
	life, cancel := context.WithCancel(ctx)
	return &GroupTransition{lifetime: life, cancel: cancel, callID: callID, hooks: h}, nil
}

func (g *GroupTransition) current() bool {
	return g != nil && !g.closed.Load() && g.lifetime.Err() == nil && g.hooks.Current()
}

// Request is called by the connected, authorized group controller, never by
// a raw inbound gateway message. Absence of a proposal is not group proof.
func (g *GroupTransition) Request(ctx context.Context, peer *rtcwire.Peer) error {
	if !g.current() || ctx == nil || peer == nil {
		return ErrIndependentGroupTransition
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.requested || !g.current() {
		return ErrIndependentGroupTransition
	}
	g.requested = true
	m := rtcwire.Message{Type: "matrix_participant_request", CallID: g.callID, Group: true}
	sent, e := peer.SendContextIfCurrent(ctx, m, g.current)
	if e != nil || !sent {
		g.cancel()
		return errors.Join(ErrIndependentGroupTransition, e)
	}
	return nil
}

// Offer handles one existing wire roster proposal. A deliberate decline is
// allowed only during read-only preflight and before aggregate quiescence.
// After switching starts, failure retires the child transaction; it never
// restores the old aggregate while child memberships may still exist.
func (g *GroupTransition) Offer(ctx context.Context, peer *rtcwire.Peer, proposal rtcwire.Message) (switchComplete bool, err error) {
	if !g.current() || ctx == nil || peer == nil {
		return false, ErrIndependentGroupTransition
	}
	task, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(g.lifetime, cancel)
	defer func() { stop(); cancel() }()
	ctx = task
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.requested || g.attempted || !g.current() || proposal.CallID != g.callID {
		g.cancel()
		return false, ErrIndependentGroupTransition
	}
	proposal.ParticipantBindings = append([]rtcwire.ParticipantBinding(nil), proposal.ParticipantBindings...)
	decline := proposal
	decline.Type = "matrix_participant_decline"
	if !rtcwire.MatchesParticipantDecline(proposal, decline) {
		g.cancel()
		return false, ErrIndependentGroupTransition
	}
	g.attempted = true
	ticket, e := g.hooks.Preflight(ctx, proposal)
	if errors.Is(e, ErrIndependentGroupUnavailable) && !g.forbidDecline && ctx.Err() == nil && g.current() {
		sent, writeErr := peer.SendContextIfCurrent(ctx, decline, g.current)
		if sent && writeErr == nil {
			return false, nil
		}
		g.cancel()
		return false, errors.Join(ErrIndependentGroupTransition, writeErr)
	}
	if e != nil || ctx.Err() != nil || !g.current() {
		g.cancel()
		return false, errors.Join(ErrIndependentGroupTransition, e, ctx.Err())
	}
	defer func() {
		if !switchComplete {
			g.cancel()
			err = errors.Join(err, g.cleanupLocked())
		}
	}()
	if e = g.hooks.QuiesceAggregate(ctx); e != nil || ctx.Err() != nil || !g.current() {
		return false, errors.Join(ErrIndependentGroupTransition, e, ctx.Err())
	}
	admitted, release, e := g.hooks.Join(ctx, g.lifetime, proposal, ticket)
	g.release = release
	if e != nil || release == nil || ctx.Err() != nil || !g.current() || admitted.Current == nil || !admitted.Current() {
		return false, errors.Join(ErrIndependentGroupTransition, e, ctx.Err())
	}
	approvedCurrent := admitted.Current
	admitted.Current = func() bool { return g.current() && approvedCurrent() }
	next, e := NewGroupPublicationRouter(g.lifetime, proposal, admitted)
	if e != nil {
		return false, e
	}
	g.router = next
	if e = next.SendReady(ctx, peer); e != nil {
		return false, e
	}
	if g.hooks.AfterReady != nil {
		if e = g.hooks.AfterReady(ctx, peer); e != nil {
			return false, e
		}
	}
	return true, nil
}

// Dispatch is called only after the ready echo actually went to the
// gateway; no parallel consumer may read that connection's media lane.
func (g *GroupTransition) Dispatch(m rtcwire.Message) (GroupRouteResult, error) {
	if !g.current() {
		return GroupRetired, ErrIndependentGroupTransition
	}
	g.mu.Lock()
	r := g.router
	g.mu.Unlock()
	if r == nil {
		return GroupRetired, ErrIndependentGroupTransition
	}
	result, e := r.Dispatch(m)
	if result == GroupRetired || e != nil {
		if e == nil && g.hooks.BeginRetirement != nil {
			wait, capture := g.hooks.BeginRetirement()
			if capture != nil || wait == nil {
				e = errors.Join(ErrIndependentGroupTransition, capture)
			} else {
				g.mu.Lock()
				g.awaitRetirement = wait
				g.mu.Unlock()
			}
		}
		return result, errors.Join(e, g.Close())
	}
	return result, nil
}

func (g *GroupTransition) cleanupLocked() error {
	var result error
	if g.router != nil {
		result = g.router.Close()
		g.router = nil
	}
	if g.release != nil {
		result = errors.Join(result, g.release())
		g.release = nil
	}
	return result
}

// Close stops publishers before releasing child memberships. It never
// touches the parent call's controller membership.
func (g *GroupTransition) Close() error {
	if g == nil {
		return nil
	}
	g.closed.Store(true)
	g.cancel()
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cleanupLocked()
}
