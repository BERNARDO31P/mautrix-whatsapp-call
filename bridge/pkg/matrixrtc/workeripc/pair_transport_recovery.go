//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

// pairRecoveryAuthority is also read by the authenticated inbound key route.
type pairRecoveryAuthority struct{ current func() bool }

type pairRecoveryTransport struct {
	target focus.Target
	room   *sfuroom.Room
	lease  *focus.TokenLease // for the receive alias only
}

type pairTransportStatus uint8

const (
	pairTerminal pairTransportStatus = iota
	pairHealthy
	pairInterrupted
)

type pairLegSet uint8

const (
	replaceSender pairLegSet = 1 << iota
	replaceReceiver
)

func pairReplacementLegs(sender, receiver pairTransportStatus, aliased bool) pairLegSet {
	if sender == pairTerminal || aliased && receiver == pairTerminal {
		return 0
	}
	var out pairLegSet
	if sender == pairInterrupted {
		out |= replaceSender
	}
	if aliased && receiver == pairInterrupted {
		out |= replaceReceiver
	}
	return out
}

type pairReplacementPlan struct {
	primary  *primaryTransport
	sender   pairRecoveryTransport
	receiver pairRecoveryTransport // present only for an independently pinned receive leg
	replace  pairLegSet
}

func physicalPairStatus(physical *sfuroom.Room) pairTransportStatus {
	switch {
	case physical.Usable():
		return pairHealthy
	case physical.RecoveryEligible():
		return pairInterrupted
	default:
		return pairTerminal
	}
}

// recoveryPlan is called under r.mu. The original pair's pinned flow controls
// the topology; a failed side room cannot authorize a different namespace.
func (r *JoinedGoRoom) recoveryPlan(flow focus.Flow) pairReplacementPlan {
	plan := pairReplacementPlan{primary: r.primary.Load()}
	if plan.primary == nil {
		return pairReplacementPlan{}
	}
	sender, ok := plan.primary.room.(*sfuroom.Room)
	if !ok || sender == nil {
		return pairReplacementPlan{}
	}
	plan.sender = pairRecoveryTransport{target: r.plan.Membership.Target, room: sender}
	if flow != plan.sender.target.Flow {
		side := r.receiveLinks[flow]
		if len(r.receiveLinks) != 1 || side.room == nil || side.room == sender || side.target.Flow != flow || side.lease == nil {
			return pairReplacementPlan{}
		}
		plan.receiver = pairRecoveryTransport{target: side.target, room: side.room, lease: side.lease}
	} else if len(r.receiveLinks) != 0 {
		return pairReplacementPlan{}
	}
	plan.replace = pairReplacementLegs(physicalPairStatus(sender), physicalPairStatus(plan.receiver.room), plan.receiver.room != nil)
	return plan
}

func (r *JoinedGoRoom) hasRecoverablePairTransport(flow focus.Flow) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.recoveryPlan(flow).replace != 0
}

type pairedCandidate struct {
	room  *sfuroom.Room
	lease *focus.TokenLease
}

func (c pairedCandidate) close() {
	if c.lease != nil {
		c.room.Close()
		c.lease.Close()
	}
}

// recoverPairTransport replaces only physically interrupted legs on their
// exact old targets. The actor has already retired its old lane generation.
// No publication or key change can resume forwarding before both candidates
// (or a proven healthy unmodified leg) and the original Matrix audience agree.
func (r *JoinedGoRoom) recoverPairTransport(task context.Context, flow focus.Flow, witness aggregateRecovery, authority *pairRecoveryAuthority, checkAudience func(context.Context, func() bool) error) (AdmittedGoMedia, error) {
	if authority == nil || authority.current == nil {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}
	proof := scopedTransportRecovery{
		current: func() bool { return witness.current(r.plan.handover) && authority.current() },
		match:   func(m AdmittedGoMedia) bool { return len(m.Peers) == 1 && len(m.devices) == 1 },
		attach: func() bool {
			previous := r.pairRecovery.Load()
			return previous == authority || previous == nil && r.pairRecovery.CompareAndSwap(nil, authority)
		},
		withdraw: func() { r.pairRecovery.CompareAndSwap(authority, nil) },
	}
	return r.recoverScopedTransport(task, flow, proof, checkAudience)
}

// scopedTransportRecovery describes the proof owned by the connected actor.
// The physical transaction never chooses a new Matrix room, audience or role.
// An independent-group controller must supply a separate immutable audience
// and provider-open epoch; pair authority alone can only rekey one recipient.
type scopedTransportRecovery struct {
	current       func() bool
	ready         func() bool // optional staging-only check; never used by the installed Room guard
	match         func(AdmittedGoMedia) bool
	attach        func() bool
	withdraw      func()
	keepOwnedRoom bool // a controller may transition to a later verified group epoch
}

func (r *JoinedGoRoom) recoverScopedTransport(task context.Context, flow focus.Flow, proof scopedTransportRecovery, checkAudience func(context.Context, func() bool) error) (AdmittedGoMedia, error) {
	if !r.membershipLive() || task == nil || task.Err() != nil || proof.current == nil || proof.match == nil ||
		proof.attach == nil || proof.withdraw == nil || !proof.current() {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	plan := r.recoveryPlan(flow)
	if plan.replace == 0 || r.outbound.Scope == nil || r.outbound.matrixCurrent == nil ||
		r.outbound.Scope != r.scope || !proof.match(r.outbound) || r.keyWatching.Load() ||
		!r.outbound.matrixCurrent() || !proof.current() {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}

	media := r.outbound
	matrixCurrent := media.matrixCurrent
	matrix := func() bool {
		return r.membershipLive() && matrixCurrent() && proof.current()
	}
	if !proof.attach() {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}
	success := false
	defer func() {
		if !success {
			proof.withdraw()
			r.cancel()
		}
	}()
	media.Scope.SuspendLocal()
	if !matrix() {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}

	setup, stop := context.WithCancel(task)
	stopLife := context.AfterFunc(r.ctx, stop)
	defer func() { stopLife(); stop() }()
	// Temporary readiness also watches any existing leg we intend to retain.
	// Long-lived token callbacks use only matrix, so they cannot recurse
	// through the eventual installed sender/receiver generation.
	staged := func() bool {
		return matrix() && (proof.ready == nil || proof.ready()) && (plan.replace&replaceSender != 0 || plan.sender.room.Usable()) &&
			(plan.receiver.room == nil || plan.replace&replaceReceiver != 0 || plan.receiver.room.Usable())
	}
	rejoin := func(work context.Context, retired pairRecoveryTransport) (pairedCandidate, error) {
		retry := retired.room.RetryReplacement
		if proof.keepOwnedRoom {
			retry = retired.room.RetryMembershipBoundReplacement
		}
		physical, lease, err := retry(work, func(attempt context.Context) (focus.JoinPermit, *focus.TokenLease, error) {
			if !staged() {
				return focus.JoinPermit{}, nil, ErrJoinedGoRoom
			}
			if checkAudience != nil {
				if err := checkAudience(attempt, staged); err != nil {
					return focus.JoinPermit{}, nil, ErrJoinedGoRoom
				}
			}
			return r.profile.FocusPermit(attempt, r.receipt.Owner, retired.target, r.plan.Policy, r.plan.Features, staged)
		}, matrix)
		return pairedCandidate{room: physical, lease: lease}, err
	}
	sender, receiver, err := stagePairedCandidates(setup, plan, rejoin)
	if err != nil {
		return AdmittedGoMedia{}, err
	}
	defer func() {
		if !success {
			sender.close()
			receiver.close()
		}
	}()
	connected := func() bool { return sender.room.Usable() && (receiver.room == nil || receiver.room.Usable()) }
	keyDelivery := media
	keyDelivery.Current = func() bool { return connected() && staged() }
	nextExpiry, index := time.Now().Add(mediaKeyMaxAge), r.keyIndex+1
	if checkAudience != nil {
		if err = checkAudience(setup, keyDelivery.Current); err != nil {
			return AdmittedGoMedia{}, ErrJoinedGoRoom
		}
	}
	if err = r.distributeSenderKey(setup, keyDelivery, index, nil); err != nil {
		return AdmittedGoMedia{}, err
	}
	if setup.Err() != nil || !keyDelivery.Current() {
		return AdmittedGoMedia{}, errors.Join(ErrJoinedGoRoom, setup.Err())
	}
	nextPrimary := plan.primary
	if plan.replace&replaceSender != 0 {
		nextPrimary = &primaryTransport{room: sender.room, lease: sender.lease}
		if !r.primary.CompareAndSwap(plan.primary, nextPrimary) {
			return AdmittedGoMedia{}, ErrJoinedGoRoom
		}
	}
	if plan.replace&replaceReceiver != 0 {
		r.receiveLinks[flow] = peerReceiveLink{target: plan.receiver.target, room: receiver.room, lease: receiver.lease}
	}
	media.Current = func() bool { return r.primary.Load() == nextPrimary && connected() && matrix() }
	r.keyExpiry.Store(&nextExpiry)
	r.keyIndex = index
	r.outbound = media
	success = true
	if plan.replace&replaceSender != 0 {
		plan.primary.close()
	}
	if plan.replace&replaceReceiver != 0 {
		plan.receiver.room.Close()
		plan.receiver.lease.Close()
	}
	return media, nil
}

// stagePairedCandidates opens the exact interrupted legs concurrently within
// the same deadline, joins both attempts, and closes any partial success.
// A retained leg never arrives with a new lease and is never owned here.
func stagePairedCandidates(task context.Context, plan pairReplacementPlan,
	rejoin func(context.Context, pairRecoveryTransport) (pairedCandidate, error)) (sender, receiver pairedCandidate, err error) {
	stage, stop := context.WithCancel(task)
	defer stop()
	type result struct {
		kind pairLegSet
		c    pairedCandidate
		err  error
	}
	results := make(chan result, 2)
	n := 0
	for _, leg := range []struct {
		kind pairLegSet
		old  pairRecoveryTransport
	}{{replaceSender, plan.sender}, {replaceReceiver, plan.receiver}} {
		if plan.replace&leg.kind == 0 {
			if leg.kind == replaceSender {
				sender.room = leg.old.room
			} else {
				receiver.room = leg.old.room
			}
			continue
		}
		n++
		go func() {
			c, err := rejoin(stage, leg.old)
			results <- result{leg.kind, c, err}
		}()
	}
	for range n {
		res := <-results
		if res.kind == replaceSender {
			sender = res.c
		} else {
			receiver = res.c
		}
		if res.err != nil || res.c.room == nil || res.c.lease == nil {
			err = errors.Join(err, ErrJoinedGoRoom, res.err)
			stop()
		}
	}
	if err = errors.Join(err, task.Err()); err != nil {
		sender.close()
		receiver.close()
		return pairedCandidate{}, pairedCandidate{}, err
	}
	return sender, receiver, nil
}
