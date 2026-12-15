//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type peerMediaRoute struct {
	flow    focus.Flow
	room    *sfuroom.Room
	matches func() bool
}

// receiveRoom exposes only an already authenticated local receive route.
// The provider publication path continues to use the primary room, not this alias.
func (r *JoinedGoRoom) receiveRoom(flow focus.Flow) *sfuroom.Room {
	if r == nil || !r.Live() {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if flow == r.plan.Membership.Target.Flow {
		return r.primarySFU()
	}
	return r.receiveLinks[flow].room
}

func (r *JoinedGoRoom) openReceiveAlias(task context.Context, target focus.Target, current, admitted func() bool) (*sfuroom.Room, error) {
	if !r.Live() || task == nil || task.Err() != nil || current == nil || !current() || admitted == nil || !admitted() || target.Flow == r.plan.Membership.Target.Flow {
		return nil, ErrUnverifiedPickup
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.receiveLinks[target.Flow]; ok {
		if existing.room.Usable() {
			return existing.room, nil
		}
		// A loss on this alias retires its generation. Do not replace a
		// physical receiver/token under a call that already used it.
		return nil, ErrUnverifiedPickup
	}
	setup, stop := context.WithCancel(task)
	roomClosed := context.AfterFunc(r.ctx, stop)
	defer func() { roomClosed(); stop() }()
	owner := r.receipt.Owner
	// Initial setup requires both the primary and exact Matrix admission.
	// The receive-only lifetime itself cannot depend on the sender's
	// physical transport: both may need independent same-target recovery.
	live := func() bool { return r.Live() && current() && admitted() }
	matrix := func() bool { return r.membershipLive() && admitted() }
	permit, lease, e := r.profile.FocusPermit(setup, owner, target, r.plan.Policy, r.plan.Features, live)
	if e != nil {
		return nil, e
	}
	life, cancel := context.WithCancel(r.ctx)
	interrupt := context.AfterFunc(setup, cancel)
	side, e := sfuroom.Connect(life, permit, matrix)
	interrupt()
	if e != nil || setup.Err() != nil || !live() || side == nil {
		cancel()
		if side != nil {
			side.Close()
		}
		lease.Close()
		return nil, errors.Join(ErrUnverifiedPickup, e, setup.Err())
	}
	if r.receiveLinks == nil {
		r.receiveLinks = make(map[focus.Flow]peerReceiveLink, 1)
	}
	r.receiveLinks[target.Flow] = peerReceiveLink{target: target, room: side, lease: lease}
	return side, nil
}

// resolvePeerReceive pins one exact previously approved Matrix media
// identity. If the authenticated peer uses the other token namespace,
// open a separate receive-only physical room on the same trusted SFU.
func (r *JoinedGoRoom) resolvePeerReceive(task context.Context, keys *mediakey.Scope, peer mediakey.Binding, allowed focus.AdmittedLiveKit, current, admitted func() bool) (peerMediaRoute, error) {
	if !r.Live() || task == nil || task.Err() != nil || current == nil || !current() {
		return peerMediaRoute{}, ErrUnverifiedPickup
	}
	want := r.plan.Membership.Target.Flow
	primary := r.receiveRoom(want)
	if primary == nil {
		return peerMediaRoute{}, ErrUnverifiedPickup
	}
	other := allowed.LegacyTarget
	usePrimary := allowed.Modern
	if want == focus.LegacyOpenID {
		other = allowed.ModernTarget
		usePrimary = allowed.Legacy
	}
	resolve := func(room *sfuroom.Room, flow focus.Flow) (peerMediaRoute, bool) {
		if room == nil {
			return peerMediaRoute{}, false
		}
		only := focus.AdmittedLiveKit{Modern: flow == focus.MSC4195, Legacy: flow == focus.LegacyOpenID}
		matches := func() bool {
			found, e := room.ResolvePeerFlow(keys, peer, only, current)
			return e == nil && found == flow
		}
		if !matches() {
			return peerMediaRoute{}, false
		}
		return peerMediaRoute{flow: flow, room: room, matches: matches}, true
	}
	started := time.Now()
	for task.Err() == nil && current() {
		if usePrimary {
			if route, ok := resolve(primary, want); ok {
				return route, nil
			}
		}
		if other.Flow != 0 && (!usePrimary || time.Since(started) > 650*time.Millisecond) {
			// Begin only after the canonical focus had a short opportunity
			// to bind. No error can choose a target not in the signed offer.
			side, e := r.openReceiveAlias(task, other, current, admitted)
			if e != nil {
				return peerMediaRoute{}, e
			}
			if route, ok := resolve(side, other.Flow); ok {
				return route, nil
			}
		}
		if !waitHumanAudio(task, 35*time.Millisecond) {
			break
		}
	}
	return peerMediaRoute{}, ErrUnverifiedPickup
}
