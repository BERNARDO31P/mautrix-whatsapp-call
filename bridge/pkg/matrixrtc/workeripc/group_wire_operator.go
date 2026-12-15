package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
)

const (
	groupInitialDelay    = 3 * time.Second
	groupRetryDelay      = 5 * time.Second
	groupOfferBudget     = 40 * time.Second
	groupRequestAttempts = 3
)

// GroupWireOperator serializes gateway negotiation with an already approved
// one-human group controller. Authentication and physical owner changes
// belong inside NewTransition, not in this inbound frame dispatcher.
type GroupWireOperator struct {
	CallID        string
	Current       func() bool
	NewTransition func(context.Context) (*GroupTransition, error)
	profiled      func(context.Context, *rtcwire.Peer, *groupBroker) (*GroupTransition, error)
	broker        *groupBroker
}
type groupBroker struct {
	bind   func(context.Context, context.Context, *rtcwire.Peer, *admission.GroupGate, uint64, AdmittedGoMedia, *groupControllerRecovery) (func() error, error)
	ready  func(context.Context, *rtcwire.Peer) error
	opened func()
	alive  func() bool
}

func (o GroupWireOperator) transition(ctx context.Context, dst *rtcwire.Peer) (*GroupTransition, error) {
	if o.profiled != nil {
		return o.profiled(ctx, dst, o.broker)
	}
	if o.NewTransition == nil {
		return nil, ErrIndependentGroupTransition
	}
	return o.NewTransition(ctx)
}

type groupTimings struct {
	initial, retry, budget time.Duration
	attempts               int
}

func (o GroupWireOperator) Run(ctx context.Context, dst *rtcwire.Peer, in <-chan rtcwire.Message) error {
	return o.run(ctx, dst, in, groupTimings{groupInitialDelay, groupRetryDelay, groupOfferBudget, groupRequestAttempts})
}

func (o GroupWireOperator) run(ctx context.Context, dst *rtcwire.Peer, in <-chan rtcwire.Message, timers groupTimings) (result error) {
	if ctx == nil || dst == nil || in == nil || o.CallID == "" || o.Current == nil || !o.Current() || o.NewTransition == nil && o.profiled == nil ||
		timers.initial < 0 || timers.retry < 0 || timers.budget <= 0 || timers.attempts < 1 {
		return ErrIndependentGroupTransition
	}
	var current *GroupTransition
	defer func() {
		if current != nil {
			result = errors.Join(result, current.Close())
		}
	}()
	var requests int
	var active, retained, everSwitched bool
	var generation uint64
	var due <-chan time.Time
	var timer *time.Timer
	schedule := func(delay time.Duration) {
		if timer != nil {
			timer.Stop()
		}
		timer = time.NewTimer(delay)
		due = timer.C
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	schedule(timers.initial)
	var replyDeadline time.Time
	for ctx.Err() == nil && o.Current() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-due:
			due = nil
			if current != nil {
				// The gateway may already be holding its old aggregate
				// pumps after a proposal. Timeout is not a retry after an
				// ambiguous transition.
				return ErrIndependentGroupTransition
			}
			if retained || active || requests >= timers.attempts {
				continue
			}
			candidate, e := o.transition(ctx, dst)
			if e != nil || candidate == nil {
				return errors.Join(ErrIndependentGroupTransition, e)
			}
			current = candidate
			current.forbidDecline = everSwitched
			requests++
			replyDeadline = time.Now().Add(timers.budget)
			request, stop := context.WithDeadline(ctx, replyDeadline)
			e = current.Request(request, dst)
			stop()
			if e != nil {
				return e
			}
			schedule(time.Until(replyDeadline))
		case m, ok := <-in:
			if !ok {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return ErrIndependentGroupTransition
			}
			if m.CallID != o.CallID {
				return ErrGatewayProtocol
			}
			if active {
				if m.Type == "whatsapp_participant_roster" || m.Type == "whatsapp_participant_unavailable" {
					return ErrGatewayProtocol
				}
				result, e := current.Dispatch(m)
				if e != nil {
					return errors.Join(ErrIndependentGroupTransition, e)
				}
				if result == GroupRetired {
					current.mu.Lock()
					wait := current.awaitRetirement
					current.mu.Unlock()
					if wait == nil {
						return ErrIndependentGroupTransition
					}
					// Only independently observed pair continuity can
					// re-open negotiation, not a quiet queue or timer.
					drain, cancel := context.WithTimeout(ctx, 15*time.Second)
					e = wait(drain)
					cancel()
					if e != nil || !o.Current() {
						return errors.Join(ErrIndependentGroupTransition, e)
					}
					current, active, requests = nil, false, 0
					schedule(min(timers.retry, time.Second))
				}
				continue
			}
			if retained || current == nil || time.Now().After(replyDeadline) {
				return ErrGatewayProtocol
			}
			switch m.Type {
			case "whatsapp_participant_unavailable":
				copy := m
				copy.Type = "matrix_participant_request"
				if !rtcwire.IsParticipantRequest(copy, o.CallID) {
					return ErrGatewayProtocol
				}
				if e := current.Close(); e != nil {
					return e
				}
				current = nil
				if requests < timers.attempts {
					schedule(timers.retry)
				} else {
					timer.Stop()
					due = nil
					if everSwitched {
						return ErrIndependentGroupTransition
					}
					retained = true
				}
			case "whatsapp_participant_roster":
				if m.Generation <= generation {
					return ErrGatewayProtocol
				}
				generation = m.Generation
				deadline, stop := context.WithDeadline(ctx, replyDeadline)
				ok, e := current.Offer(deadline, dst, m)
				stop()
				timer.Stop()
				due = nil
				if e != nil {
					return e
				}
				if ok {
					active, everSwitched = true, true
					continue
				}
				// The only clean fallback is a decline proved and written
				// by read-only preflight, before quiescing or joining.
				if e = current.Close(); e != nil {
					return e
				}
				current = nil
				retained = true
			default:
				return ErrGatewayProtocol
			}
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return ErrIndependentGroupTransition
}
