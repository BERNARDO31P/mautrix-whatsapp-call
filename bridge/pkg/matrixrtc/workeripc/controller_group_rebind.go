//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"errors"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
)

// RebindControllerGroupKeys consumes the original controller media scope
// once and installs a fresh key fan-out only after a separately captured
// profile-backed group roster. It does not start a group transition or
// create memberships, and it cannot restore the previous pair.
func (r *JoinedGoRoom) RebindControllerGroupKeys(ctx context.Context, req, proposal rtcwire.Message, old AdmittedGoMedia,
	localFeed *prepared.DeviceGroupFeed, group *admission.GroupGate, quiesce func(context.Context) error, register RegisterGoMedia) (AdmittedGoMedia, error) {
	if !r.Live() || ctx == nil || ctx.Err() != nil || register == nil || quiesce == nil || localFeed == nil || group == nil ||
		!localFeed.Owns(r.profile, group) || old.Scope == nil || !validCall(req) || !req.Group || req.GhostMXID != req.BridgeBotMXID ||
		req.GhostMXID != r.receipt.Owner.User || req.RoomID != r.receipt.Owner.Room || req.SlotID != r.receipt.Owner.Slot ||
		proposal.CallID != req.CallID || !group.MatchesCall(req.CallID, req.RoomID, req.SlotID, req.GhostMXID, req.ExpectedUserMXID,
		r.receipt.Format, proposal.Generation, len(proposal.ParticipantBindings)) {
		return AdmittedGoMedia{}, ErrIndependentGroupTransition
	}
	ready := proposal
	ready.Type = "matrix_participant_ready"
	if !rtcwire.MatchesParticipantReady(proposal, ready) {
		return AdmittedGoMedia{}, ErrIndependentGroupTransition
	}
	plan, e := group.PinLocalSender(proposal.Generation, r.LocalPeer())
	if e != nil {
		return AdmittedGoMedia{}, e
	}
	want := plan.Snapshot()
	r.mu.Lock()
	original := r.outbound
	known := exactOriginalGroupAnchor(original, old)
	if !known && r.outbound.Scope == nil && r.plan.handover != nil && r.plan.handover.current.Load().phase == groupStaging {
		original = r.groupAnchor
		known = exactOriginalGroupAnchor(original, old)
	}
	r.mu.Unlock()
	if !known || !originalHumanRemains(want, original) || !r.groupRebinding.CompareAndSwap(false, true) {
		return AdmittedGoMedia{}, ErrIndependentGroupTransition
	}
	// Physically quiesce the old sender and detach its uplink before the
	// scope is consumed. This callback is mandatory because no transport
	// key operation can recall RTP already handed to the wire.
	if e = quiesce(ctx); e != nil || ctx.Err() != nil {
		return AdmittedGoMedia{}, errors.Join(ErrIndependentGroupTransition, e, ctx.Err())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	initial := r.scope == original.Scope && r.outbound.Generation == original.Generation
	next := r.scope == nil && r.outbound.Scope == nil && exactOriginalGroupAnchor(r.groupAnchor, original) &&
		r.plan.handover != nil && r.plan.handover.current.Load().phase == groupStaging
	if !r.Live() || !localFeed.Owns(r.profile, group) || !plan.Live() || (!initial && !next) {
		r.cancel()
		return AdmittedGoMedia{}, ErrIndependentGroupTransition
	}
	if initial {
		r.groupAnchor = original
	}
	// Revocation is irreversible before any fresh send-to-device can
	// happen. The old call's retained guard cannot see the new key expiry.
	r.mediaVersion.Add(1)
	if r.release != nil {
		r.release()
		r.release = nil
	}
	if r.scope != nil {
		r.scope.Close()
	}
	for flow, side := range r.receiveLinks {
		side.room.Close()
		side.lease.Close()
		delete(r.receiveLinks, flow)
	}
	r.scope = nil
	r.outbound = AdmittedGoMedia{}
	r.keyExpiry.Store(nil)
	newScope, e := r.activateMediaKeysLocked(ctx, plan, r.keyIndex+1, register)
	if e != nil {
		r.cancel()
	}
	return newScope, e
}

func exactOriginalGroupAnchor(a, b AdmittedGoMedia) bool {
	return a.Scope != nil && a.Scope == b.Scope && a.Generation == b.Generation && a.Local == b.Local &&
		len(a.Peers) == 1 && len(a.devices) == 1 && len(b.Peers) == 1 && len(b.devices) == 1 &&
		a.Peers[0] == b.Peers[0] && a.devices[0] == b.devices[0]
}

// retireControllerGroupMedia consumes the old group key scope after its
// worker lanes have stopped. The controller membership is not left.
func (r *JoinedGoRoom) retireControllerGroupMedia(old AdmittedGoMedia) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.Live() || r.plan.handover == nil || r.plan.handover.current.Load().phase != groupRetiring ||
		!exactOriginalGroupAnchor(r.groupAnchor, old) || r.scope == nil || r.outbound.Scope != r.scope || len(r.outbound.Peers) < 2 {
		return ErrIndependentGroupTransition
	}
	r.mediaVersion.Add(1)
	if r.release != nil {
		r.release()
		r.release = nil
	}
	r.scope.Close()
	for flow, side := range r.receiveLinks {
		side.room.Close()
		side.lease.Close()
		delete(r.receiveLinks, flow)
	}
	r.scope = nil
	r.outbound = AdmittedGoMedia{}
	r.keyExpiry.Store(nil)
	r.groupRebinding.Store(false)
	return nil
}

func originalHumanRemains(group admission.MediaSnapshot, old AdmittedGoMedia) bool {
	if len(old.Peers) != 1 || len(old.devices) != 1 || len(group.Peers) < 2 {
		return false
	}
	prior, verified := old.Peers[0], old.devices[0]
	for _, peer := range group.Peers {
		if peer.Device == verified && peer.Peer.User == prior.User && peer.Peer.Device == prior.Device &&
			peer.Peer.Member == prior.Member && peer.Peer.JoinMS == prior.LegacyJoinedMS {
			return true
		}
	}
	return false
}
