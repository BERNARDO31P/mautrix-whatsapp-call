//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"slices"
	"sync/atomic"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

// groupControllerRecovery is owned by one already proved independent epoch.
// It never authorizes a provider transition or its original aggregate pair.
type groupControllerRecovery struct {
	room      *JoinedGoRoom
	original  AdmittedGoMedia
	current   func() bool // provider-open + exact Matrix authority, never physical readiness
	children  func() bool
	media     atomic.Pointer[AdmittedGoMedia]
	repairing atomic.Bool
}

func (a *groupControllerRecovery) senderCurrent() bool {
	if a == nil {
		return false
	}
	m := a.media.Load()
	return m != nil && m.Current != nil && m.Current()
}

func (a *groupControllerRecovery) matches(m AdmittedGoMedia) bool {
	o := a.original
	return m.Scope != nil && m.Scope == o.Scope && m.Local == o.Local && m.Generation == o.Generation &&
		len(m.Peers) >= 2 && len(m.Peers) == len(m.devices) &&
		slices.Equal(m.Peers, o.Peers) && slices.Equal(m.devices, o.devices)
}

func (r *JoinedGoRoom) groupTransportOwnerLive() bool {
	if r.Live() {
		return true
	}
	a := r.controllerGroup.Load()
	return a != nil && r.membershipLive() && a.current() && a.children() &&
		(a.repairing.Load() || r.ownedPhysicalSFU().RecoveryEligible())
}

func (a *groupControllerRecovery) recover(task context.Context, flow focus.Flow) (AdmittedGoMedia, error) {
	if task == nil || task.Err() != nil || !a.current() || !a.children() || !a.repairing.CompareAndSwap(false, true) {
		return AdmittedGoMedia{}, ErrIndependentGroupTransition
	}
	defer a.repairing.Store(false)
	guard := func() bool { return a.room.controllerGroup.Load() == a && a.current() }
	proof := scopedTransportRecovery{
		current:       guard,
		keepOwnedRoom: true,
		ready:         a.children,
		match:         a.matches,
		attach:        guard,
		withdraw: func() {
			a.room.controllerGroup.CompareAndSwap(a, nil)
		},
	}
	media, err := a.room.recoverScopedTransport(task, flow, proof, nil)
	if err != nil {
		return AdmittedGoMedia{}, err
	}
	a.media.Store(&media)
	return media, nil
}
