//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"slices"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

// groupChildAuthority is created only for a previously admitted profiled child
// and pinned to the exact activated scope. It cannot authorize a pair or the
// group controller, and it cannot retarget the focus, identity or recipients.
type groupChildAuthority struct {
	current  func() bool // lifetime authority: must not query child transports
	ready    func() bool // staging authority: verify the isolated physical loss
	original AdmittedGoMedia
}

func (r *JoinedGoRoom) recoverGroupChild(task context.Context, retired *sfuroom.Room, a *groupChildAuthority) (AdmittedGoMedia, error) {
	if task == nil || task.Err() != nil || a == nil || a.current == nil || a.ready == nil || !a.current() || !a.ready() || !retired.RecoveryEligible() {
		return AdmittedGoMedia{}, ErrGroupPublication
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old := r.primary.Load()
	m := r.outbound
	if old == nil || old.room != retired || r.keyWatching.Load() || len(r.receiveLinks) != 0 || r.groupRebinding.Load() ||
		m.Scope == nil || m.Scope != r.scope || m.Scope != a.original.Scope ||
		m.Generation != a.original.Generation || m.Local != a.original.Local || len(m.Peers) == 0 ||
		!slices.Equal(m.Peers, a.original.Peers) || !slices.Equal(m.devices, a.original.devices) ||
		m.matrixCurrent == nil || !m.matrixCurrent() || !a.current() {
		return AdmittedGoMedia{}, ErrGroupPublication
	}
	if previous := r.childRecovery.Load(); previous != a && (previous != nil || !r.childRecovery.CompareAndSwap(nil, a)) {
		return AdmittedGoMedia{}, ErrGroupPublication
	}
	success := false
	defer func() {
		if !success {
			r.childRecovery.CompareAndSwap(a, nil)
			r.cancel()
		}
	}()
	matrixCurrent := m.matrixCurrent
	matrix := func() bool { return a.current() && matrixCurrent() }
	m.Scope.SuspendLocal()
	target := r.plan.Membership.Target
	physical, lease, err := retired.RetryReplacement(task, func(attempt context.Context) (focus.JoinPermit, *focus.TokenLease, error) {
		if !a.ready() {
			return focus.JoinPermit{}, nil, ErrGroupPublication
		}
		return r.profile.FocusPermit(attempt, r.receipt.Owner, target, r.plan.Policy, r.plan.Features, matrix)
	}, matrix)
	if err != nil {
		return AdmittedGoMedia{}, err
	}
	next := &primaryTransport{room: physical, lease: lease}
	defer func() {
		if !success {
			next.close()
		}
	}()
	temporary := m
	temporary.Current = func() bool { return next.usable() && matrix() && a.ready() }
	index, expiry := r.keyIndex+1, time.Now().Add(mediaKeyMaxAge)
	if err = r.distributeSenderKey(task, temporary, index, nil); err != nil {
		return AdmittedGoMedia{}, err
	}
	if task.Err() != nil || !temporary.Current() || !r.primary.CompareAndSwap(old, next) {
		return AdmittedGoMedia{}, ErrGroupPublication
	}
	old.close()
	m.Current = func() bool { return r.primary.Load() == next && next.usable() && matrix() }
	r.keyIndex, r.outbound = index, m
	r.keyExpiry.Store(&expiry)
	success = true
	return m, nil
}

func (r *JoinedGoRoom) ownedPhysicalSFU() *sfuroom.Room {
	if p := r.primary.Load(); p != nil {
		physical, _ := p.room.(*sfuroom.Room)
		return physical
	}
	return nil
}
