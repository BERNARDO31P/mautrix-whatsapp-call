//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

// GoOutgoingRoomPlan is created by the per-device runtime only, after opening
// authenticated room observers and pinned durable key routes. It is not decoded
// from gateway fields. The admission Gate remains the exact one used to dial.
type GoOutgoingRoomPlan struct {
	Setup            OutgoingSetup
	Room             PreparedRoomPlan
	Register         RegisterGoMedia
	InviteLookup     func(context.Context, func() bool) error
	recoveryAudience func(context.Context, func() bool) error
	Bitrate          int
	FFmpeg           string
	GroupOperator    func(context.Context, rtcwire.Message, *JoinedGoRoom, AdmittedGoMedia) (*GroupWireOperator, error)
	Video            func(context.Context, rtcwire.Message, *JoinedGoRoom, AdmittedGoMedia) (*GoVideoLanes, error)
}

type GoOutgoingRoomPlanner func(task, lifetime context.Context, req rtcwire.Message) (GoOutgoingRoomPlan, error)

// GoOutgoingCallHooks assembles the Go session owner behind the existing wire
// call loop. It does not supply deployment discovery or incoming readiness.
// A group without a separately admitted transition retains the aggregate.
func GoOutgoingCallHooks(plan GoOutgoingRoomPlanner) OutgoingHooks {
	if plan == nil {
		return OutgoingHooks{}
	}
	return OutgoingHooks{SetupScoped: func(task, lifetime context.Context, req rtcwire.Message) (OutgoingSetup, error) {
		p, e := plan(task, lifetime, req)
		if e != nil {
			return OutgoingSetup{}, e
		}
		if e = p.validate(req); e != nil {
			return OutgoingSetup{}, e
		}
		s := p.Setup
		oldCheck := s.CheckTransport
		s.CheckTransport = func(raw []json.RawMessage) error {
			if oldCheck != nil {
				if e := oldCheck(raw); e != nil {
					return e
				}
			}
			_, e := p.Room.Policy.ResolvePeerLiveKit(raw, req.ExpectedUserMXID)
			return e
		}
		s.Join = p.join
		return s, nil
	}}
}

func (p GoOutgoingRoomPlan) validate(req rtcwire.Message) error {
	profile := p.Room.Profile
	local := p.Room.Membership
	if profile == nil || !profile.Live() || p.Setup.Gate == nil || p.Setup.Gate.IncomingMode() || p.Register == nil || p.Setup.Current == nil ||
		!p.Setup.Current() || local.Room != req.RoomID || local.Slot != req.SlotID || profile.Pin().User != req.GhostMXID {
		return ErrOutgoingUnavailable
	}
	format := membership.MSC
	if req.MembershipFormat == "room_state" {
		format = membership.RoomState
	}
	if format != local.Format || !p.Setup.Gate.MatchesCall(req.RoomID, req.SlotID, req.GhostMXID, req.ExpectedUserMXID, req.ExpectedDevice, format) {
		return ErrOutgoingUnavailable
	}
	return nil
}

type partialGoOutgoing struct {
	room  *JoinedGoRoom
	video *GoVideoLanes
}

func (p partialGoOutgoing) Run(context.Context, *GatewayIngress, *rtcwire.Peer) error {
	return ErrConnectedMedia
}
func (p partialGoOutgoing) Close() error {
	if p.room == nil {
		return nil
	}
	ctx, stop := context.WithTimeout(context.WithoutCancel(p.room.ctx), 30*time.Second)
	defer stop()
	var video error
	if p.video != nil && p.video.Close != nil {
		video = p.video.Close()
	}
	return errors.Join(video, p.room.Close(ctx))
}

func (p GoOutgoingRoomPlan) join(task, lifetime context.Context, req rtcwire.Message, remote admission.Peer, fresh trust.Result, initial EarlyMediaState) (ConnectedCall, error) {
	if p.validate(req) != nil || task.Err() != nil || !fresh.Proof.Confirmed || fresh.Proof.User != remote.User || fresh.Proof.Device != remote.Device ||
		remote.User != req.ExpectedUserMXID || remote.Device != req.ExpectedDevice {
		return nil, ErrOutgoingUnavailable
	}
	plan := p.Room
	plan.Membership.Video = req.Video
	if plan.Membership.Format == membership.MSC {
		// The controller distributes the fresh room key only to the one
		// vetted Matrix human. Independent child devices own another plan.
		plan.Membership.RoomRecipients.Approved = []admission.DeviceProof{fresh.Proof}
	}
	joinCtx, stopJoin := context.WithTimeout(task, 35*time.Second)
	room, e := JoinPreparedRoom(joinCtx, lifetime, plan)
	stopJoin()
	partial := partialGoOutgoing{room: room}
	if e != nil {
		return partial, e
	}
	pin := plan.Profile.Pin()
	own := admission.DeviceProof{User: pin.User, Device: pin.Device, SigningKey: pin.Signing, IdentityKey: pin.Identity, Confirmed: true}
	var exact admission.CallMediaPlan
	for task.Err() == nil && p.Setup.Current() && room.Live() {
		exact, e = p.Setup.Gate.PinOutgoingMedia(room.LocalPeer(), remote, own, fresh.Proof)
		if e == nil {
			break
		}
		if errors.Is(e, admission.ErrDevice) || !waitHumanAudio(task, 35*time.Millisecond) {
			return partial, e
		}
	}
	if !exact.Live() || task.Err() != nil {
		return partial, ErrUnverifiedPickup
	}
	keys, e := room.ActivateMediaKeys(task, exact, 0, p.Register)
	if e != nil {
		return partial, e
	}
	if len(keys.Peers) != 1 {
		return partial, ErrUnverifiedPickup
	}
	raw, e := p.Setup.Gate.PinnedDialTransports(remote)
	if e != nil {
		return partial, e
	}
	allowed, e := p.Room.Policy.ResolvePeerLiveKit(raw, remote.User)
	if e != nil {
		return partial, e
	}
	original := keys.Current
	matrixCurrent := func() bool { return p.Setup.Current() && exact.Live() && keys.matrixCurrent() }
	ownerCurrent := func() bool { return matrixCurrent() && original() }
	route, e := room.resolvePeerReceive(task, keys.Scope, keys.Peers[0], allowed, ownerCurrent, matrixCurrent)
	if e != nil {
		return partial, e
	}
	humanFlow, identityCurrent := route.flow, route.matches
	keys.Current = func() bool { return original() && identityCurrent() }
	keys.peerOffers = raw
	var group *GroupWireOperator
	if req.Group && p.GroupOperator != nil {
		group, e = p.GroupOperator(task, req, room, keys)
		if e != nil {
			return partial, errors.Join(ErrIndependentGroupUnavailable, e)
		}
	}
	if hasGoVideoLanes(req) {
		// Direct voice calls can negotiate video later. These lanes
		// hold no video publication or running codec at voice pickup.
		if p.Video != nil && req.Video {
			partial.video, e = p.Video(task, req, room, keys)
		} else {
			partial.video, e = NewGoVideoLanes(task, req, room, keys, humanFlow, initial, p.FFmpeg, 1, group != nil)
		}
		if e != nil {
			return partial, e
		}
	}
	call, e := PrepareGoConnectedRoom(task, GoConnectedRoomConfig{Request: req, Joined: room, Media: keys,
		Human: keys.Peers[0], HumanFlow: humanFlow, Initial: initial, FFmpeg: p.FFmpeg, Bitrate: p.Bitrate,
		PickupCurrent: identityCurrent, RecoveryCurrent: func() bool { return p.Setup.Current() && exact.Live() }, recoveryAudience: p.recoveryAudience, Video: partial.video, GroupOperator: group, InviteLookup: p.InviteLookup})
	if call != nil {
		return call, e
	}
	return partial, e
}
