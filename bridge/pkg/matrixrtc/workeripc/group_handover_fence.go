package workeripc

import (
	"context"
	"sync/atomic"
	"time"
)

type groupHandoverPhase uint8

const (
	groupPair groupHandoverPhase = iota
	groupStaging
	groupActive
	groupRetiring
	groupClosed
)

type groupHandoverState struct {
	phase    groupHandoverPhase
	deadline time.Time
	staging  context.Context
	verified func() bool
	onlyPair func() bool
}

// groupHandoverFence deliberately does not authorize any media in its
// staging phase. It preserves only the existing controller and gateway
// while the old pair is quiesced and the independent group is checked.
type groupHandoverFence struct {
	owner   func() bool
	pair    func() bool
	current atomic.Pointer[groupHandoverState]
}

func newGroupHandoverFence(owner, pair func() bool) *groupHandoverFence {
	if owner == nil || pair == nil {
		return nil
	}
	f := &groupHandoverFence{owner: owner, pair: pair}
	f.current.Store(&groupHandoverState{phase: groupPair})
	return f
}

func (f *groupHandoverFence) live(s *groupHandoverState) bool {
	if s == nil || s.phase == groupClosed || !f.owner() {
		return false
	}
	switch s.phase {
	case groupPair:
		return f.pair()
	case groupStaging:
		return s.staging != nil && s.staging.Err() == nil && time.Now().Before(s.deadline)
	case groupActive:
		return s.verified != nil && s.verified()
	case groupRetiring:
		return s.staging != nil && s.staging.Err() == nil && time.Now().Before(s.deadline) && s.verified != nil && s.verified()
	}
	return false
}

func (f *groupHandoverFence) check(s *groupHandoverState) bool {
	if !f.live(s) {
		// An observed owner/roster loss consumes the current generation.
		// Never overwrite a separately established phase.
		if s.phase != groupClosed {
			f.current.CompareAndSwap(s, &groupHandoverState{phase: groupClosed})
		}
		return false
	}
	return f.current.Load() == s
}

func (f *groupHandoverFence) ownsController() bool {
	return f.check(f.current.Load())
}

func (f *groupHandoverFence) pairMedia() bool {
	s := f.current.Load()
	return s.phase == groupPair && f.check(s)
}

// aggregateRecovery pins the exact, still-verified pair phase. In particular
// controller ownership alone also holds during an independent handover and
// cannot authorize a replacement aggregate publisher or a sender key.
type aggregateRecovery struct {
	fence *groupHandoverFence
	state *groupHandoverState
}

func (f *groupHandoverFence) pinAggregateRecovery() aggregateRecovery {
	if f == nil {
		return aggregateRecovery{}
	}
	w := aggregateRecovery{fence: f, state: f.current.Load()}
	if !w.current(f) {
		return aggregateRecovery{}
	}
	return w
}

func (w aggregateRecovery) current(f *groupHandoverFence) bool {
	if f == nil {
		return w.fence == nil && w.state == nil
	}
	return w.fence == f && w.state != nil && w.state.phase == groupPair &&
		f.current.Load() == w.state && f.check(w.state)
}

// stage requires a completed physical quiescence and a still-current pair.
// A failed or timed out transition cannot return to the old pair.
func (f *groupHandoverFence) stage(ctx context.Context, quiesced func() bool) bool {
	if ctx == nil || ctx.Err() != nil || quiesced == nil || !quiesced() {
		return false
	}
	deadline, ok := ctx.Deadline()
	if !ok || !time.Now().Before(deadline) {
		return false
	}
	before := f.current.Load()
	if before.phase != groupPair && before.phase != groupRetiring || !f.live(before) ||
		before.phase == groupRetiring && (before.onlyPair == nil || !before.onlyPair()) {
		return false
	}
	staged := &groupHandoverState{phase: groupStaging, deadline: deadline, staging: ctx}
	if !f.current.CompareAndSwap(before, staged) {
		return false
	}
	if ctx.Err() != nil || !f.live(staged) {
		f.retire()
		return false
	}
	return true
}

func (f *groupHandoverFence) activateGroup(ctx context.Context, verified func() bool) bool {
	before := f.current.Load()
	if ctx == nil || ctx.Err() != nil || before.phase != groupStaging || !f.live(before) || verified == nil || !verified() {
		return false
	}
	next := &groupHandoverState{phase: groupActive, verified: verified}
	if !f.current.CompareAndSwap(before, next) {
		return false
	}
	if ctx.Err() != nil || !time.Now().Before(before.deadline) || !f.live(next) {
		f.retire()
		return false
	}
	return true
}

// beginRetirement is invoked after an exact provider barrier, while the
// prior group proof is still current. It first removes all media permission,
// then owns bounded observation only. No result from it restores the old pair.
func (f *groupHandoverFence) beginRetirement(ctx context.Context, observed, onlyPair func() bool) bool {
	if ctx == nil || ctx.Err() != nil || observed == nil || onlyPair == nil || !observed() {
		return false
	}
	deadline, ok := ctx.Deadline()
	if !ok || !time.Now().Before(deadline) {
		return false
	}
	before := f.current.Load()
	if before.phase != groupActive || !f.live(before) {
		return false
	}
	next := &groupHandoverState{phase: groupRetiring, staging: ctx, deadline: deadline, verified: observed, onlyPair: onlyPair}
	if !f.current.CompareAndSwap(before, next) {
		return false
	}
	if !f.live(next) {
		f.retire()
		return false
	}
	return true
}

func (f *groupHandoverFence) retiredPair() bool {
	s := f.current.Load()
	return s.phase == groupRetiring && f.check(s) && s.onlyPair != nil && s.onlyPair() && f.current.Load() == s
}

func (f *groupHandoverFence) groupMedia() bool {
	s := f.current.Load()
	return s.phase == groupActive && f.check(s)
}

func (f *groupHandoverFence) retire() {
	f.current.Store(&groupHandoverState{phase: groupClosed})
}
