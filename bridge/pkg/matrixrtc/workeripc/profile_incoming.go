//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/id"
)

const incomingRingWindow = 90 * time.Second

// IncomingHooks provides scoped modern and legacy MatrixRTC invitations.
func (r *GoProfileRuntime) IncomingHooks() IncomingHooks {
	return IncomingHooks{
		Ready: func() bool {
			if !r.Live() || r.config.Slots == nil || r.config.SlotBackend == nil {
				return false
			}
			_, ok := r.inbox.CurrentWitness()
			return ok
		},
		Setup: func(task, lifetime context.Context, req rtcwire.Message) (IncomingSetup, error) {
			if !r.Live() || (req.MembershipFormat == "msc" && (r.config.Slots == nil || r.config.SlotBackend == nil)) || (req.MembershipFormat == "room_state" && r.config.LegacyLeave == nil) {
				return IncomingSetup{}, ErrIncomingUnavailable
			}
			if req.Video {
				if e := r.prepareVideo(task); e != nil {
					return IncomingSetup{}, e
				}
			}
			p, e := r.prepareRoom(task, lifetime, req)
			if e != nil {
				return IncomingSetup{}, e
			}
			return IncomingSetup{Gate: p.feed.Gate(), Replay: r.config.Replay, DeviceQuery: r.config.Profile, ValidatedDevices: p.deviceStore,
				Current: p.ready, Slots: r.config.Slots, SlotBackend: r.config.SlotBackend, StableSlot: p.room.Membership.StableMemberType,
				Join: func(task, lifetime context.Context, req rtcwire.Message) (IncomingCall, error) {
					return r.joinIncoming(task, lifetime, req, p)
				},
			}, nil
		},
	}
}

type goIncomingOwner struct {
	runtime  *GoProfileRuntime
	req      rtcwire.Message
	approved approvedGoRoom
	room     *JoinedGoRoom
	invite   admission.RingInvite
	lifetime context.Context
	session  *GoConnectedRoomCall
	video    *GoVideoLanes
	cursor   uint64
	declined atomic.Pointer[trust.Result]
	once     sync.Once
	closeErr error
}

var _ IncomingCall = (*goIncomingOwner)(nil)

func (r *GoProfileRuntime) joinIncoming(task, lifetime context.Context, req rtcwire.Message, p approvedGoRoom) (IncomingCall, error) {
	if !p.ready() || task.Err() != nil || !p.grant.matches(requestRoute(req)) {
		return nil, ErrIncomingUnavailable
	}
	joining, stop := context.WithTimeout(task, 35*time.Second)
	defer stop()
	room, e := JoinPreparedRoom(joining, lifetime, p.room)
	h := &goIncomingOwner{runtime: r, req: req, approved: p, room: room, lifetime: lifetime}
	if e != nil {
		return h, e
	}
	for p.ready() && room.Live() && joining.Err() == nil {
		h.invite, e = room.Ring(joining, p.feed.Gate(), req.ExpectedUserMXID, !req.Group)
		if e == nil {
			h.cursor = h.invite.Revision()
			return h, nil
		}
		// ErrTopology before this local join is visible can be retried.
		// An attempted send or an uncertain response is never reissued.
		if !errors.Is(e, admission.ErrTopology) || !waitHumanAudio(joining, 35*time.Millisecond) {
			return h, e
		}
	}
	return h, ErrUnverifiedPickup
}
func (h *goIncomingOwner) InvitationID() string       { return h.invite.Event() }
func (h *goIncomingOwner) Controller() admission.Peer { return h.room.LocalPeer() }
func (h *goIncomingOwner) currentInvite() bool {
	return h.room.Live() && h.approved.ready() && h.invite.Current()
}

func (h *goIncomingOwner) decision(peer admission.Peer, dev trust.Result) PickupDecision {
	return PickupDecision{Room: h.req.RoomID, Slot: h.req.SlotID, Invitation: h.invite.Event(), Peer: peer, Device: dev}
}

func (h *goIncomingOwner) readDecline(ctx context.Context) error {
	if h.req.Group {
		return nil
	}
	now := time.Now()
	items, latest, e := h.approved.feed.ControlsAfter(h.cursor)
	if e != nil {
		return e
	}
	first := h.approved.approved[h.approved.grant.Route.Device]
	alsoApproved := make([]admission.DeviceProof, 0, len(h.approved.approved)-1)
	for device, result := range h.approved.approved {
		if device != first.Proof.Device {
			alsoApproved = append(alsoApproved, result.Proof)
		}
	}
	scope := prepared.DirectDeclineScope{Room: id.RoomID(h.req.RoomID), Slot: h.req.SlotID, Invitation: id.EventID(h.invite.Event()),
		Epoch: h.approved.epoch, Since: h.invite.Revision(), Callee: first.Proof, AlsoApproved: alsoApproved, IssuedAt: h.invite.IssuedAt(),
		Matched: func(p admission.DeviceProof) {
			pin := h.approved.approved[p.Device]
			if pin.Proof == p {
				h.declined.Store(&pin)
			}
		},
		Deadline: h.invite.IssuedAt().Add(incomingRingWindow), Current: h.currentInvite}
	check, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	yes, e := h.runtime.config.Profile.MatchDeclines(check, h.approved.room.Membership.State, scope, items, now)
	if e != nil {
		return e
	}
	if yes && h.declined.Load() == nil {
		return ErrUnverifiedPickup
	}

	h.cursor = latest
	return nil
}

func (h *goIncomingOwner) declineDecision() PickupDecision {
	dev := *h.declined.Load()
	d := h.decision(admission.Peer{User: dev.Proof.User, Device: dev.Proof.Device}, dev)
	d.ExplicitDecline = true
	d.Current = h.currentInvite
	return d
}

func (h *goIncomingOwner) WaitPickup(task context.Context) (PickupDecision, error) {
	if h == nil || task == nil || task.Err() != nil || !h.currentInvite() {
		return PickupDecision{}, ErrUnverifiedPickup
	}
	var accepted admission.IncomingAcceptance
	for task.Err() == nil && h.currentInvite() {
		if e := h.readDecline(task); e != nil {
			return PickupDecision{}, e
		}
		if h.declined.Load() != nil {
			return h.declineDecision(), nil
		}
		a, e := h.invite.AcceptingJoin()
		if e == nil {
			accepted = a
			break
		}
		if !waitHumanAudio(task, 40*time.Millisecond) {
			break
		}
	}
	if !accepted.Current() {
		return PickupDecision{}, ErrUnverifiedPickup
	}
	peer := accepted.Peer()
	pinned, exists := h.approved.approved[peer.Device]
	if !exists || peer.User != h.req.ExpectedUserMXID {
		return PickupDecision{}, ErrUnverifiedPickup
	}
	fresh, e := trust.Refresh(task, h.runtime.config.Profile, h.approved.deviceStore, peer.User, peer.Device)
	if e != nil || !fresh.Same(pinned) || !accepted.Current() {
		return PickupDecision{}, errors.Join(ErrUnverifiedPickup, e)
	}

	// Monitor direct rejection also during key transfer and media probing.
	// A valid decline cancels those pre-answer operations; no provider
	// acceptance or real caller media is emitted by this owner.
	work, stopWork := context.WithCancel(task)
	done := make(chan error, 1)
	var controlFailed atomic.Bool
	go func() {
		for work.Err() == nil && h.currentInvite() && !h.req.Group {
			e := h.readDecline(work)
			if work.Err() != nil {
				break
			}
			if e != nil || h.declined.Load() != nil {
				controlFailed.Store(true)
				stopWork()
				done <- e
				return
			}
			if !waitHumanAudio(work, 75*time.Millisecond) {
				break
			}
		}
		done <- nil
	}()
	decision, err := h.prepareAccepted(work, accepted, fresh)
	stopWork()
	controlErr := <-done
	if controlErr != nil {
		return PickupDecision{}, controlErr
	}
	if h.declined.Load() != nil {
		return h.declineDecision(), nil
	}
	if controlFailed.Load() {
		return PickupDecision{}, ErrUnverifiedPickup
	}
	if err != nil {
		return PickupDecision{}, err
	}
	if err = h.readDecline(task); err != nil {
		return PickupDecision{}, err
	}
	if h.declined.Load() != nil {
		return h.declineDecision(), nil
	}
	if !h.approved.selectDevice(fresh.Proof.Device) || !decision.Current() {
		return PickupDecision{}, ErrUnverifiedPickup
	}
	return decision, nil
}

func (h *goIncomingOwner) prepareAccepted(task context.Context, accepted admission.IncomingAcceptance, fresh trust.Result) (PickupDecision, error) {
	local := h.runtime.config.Profile.Pin()
	own := admission.DeviceProof{User: local.User, Device: local.Device, SigningKey: local.Signing, IdentityKey: local.Identity, Confirmed: true}
	plan, e := accepted.PinMedia(own, fresh.Proof)
	if e != nil {
		return PickupDecision{}, e
	}
	raw, e := accepted.Transports()
	if e != nil {
		return PickupDecision{}, e
	}
	allowed, e := h.approved.room.Policy.ResolvePeerLiveKit(raw, fresh.Proof.User)
	if e != nil {
		return PickupDecision{}, e
	}
	keys, e := h.room.ActivateMediaKeys(task, plan, 0, h.runtime.routes.RegisterMedia)
	if e != nil || len(keys.Peers) != 1 {
		return PickupDecision{}, errors.Join(ErrUnverifiedPickup, e)
	}
	original := keys.Current
	owned := func() bool { return original() && h.approved.ready() && h.declined.Load() == nil }
	matrixCurrent := func() bool {
		return accepted.Current() && keys.matrixCurrent() && h.approved.ready() && h.declined.Load() == nil
	}
	route, e := h.room.resolvePeerReceive(task, keys.Scope, keys.Peers[0], allowed, owned, matrixCurrent)
	if e != nil {
		return PickupDecision{}, e
	}
	flow := route.flow
	keys.Current = func() bool { return original() && route.matches() }
	keys.peerOffers = raw
	config := h.runtime.config
	grant := h.approved.grant
	grant.Route.Device, grant.IncomingDevices = fresh.Proof.Device, nil
	group, e := h.runtime.makeGroupOperator(task, h.req, grant, h.room, keys)
	if e != nil {
		return PickupDecision{}, e
	}
	if hasGoVideoLanes(h.req) {
		h.video, e = NewGoVideoLanes(task, h.req, h.room, keys, flow, EarlyMediaState{}, config.FFmpeg, 1, group != nil)
		if e != nil {
			return PickupDecision{}, e
		}
	}
	explicit := func() bool { return accepted.Current() && owned() }
	h.session, e = PrepareGoConnectedRoom(task, GoConnectedRoomConfig{Request: h.req, Joined: h.room, Media: keys, Human: keys.Peers[0],
		HumanFlow: flow, PickupCurrent: explicit, RecoveryCurrent: func() bool {
			return accepted.Current() && plan.Live() && h.approved.ready() && h.declined.Load() == nil
		}, Bitrate: config.Bitrate, FFmpeg: config.FFmpeg, Video: h.video, GroupOperator: group})
	if e != nil {
		return PickupDecision{}, e
	}
	decision := h.decision(accepted.Peer(), fresh)
	decision.ExplicitAccept, decision.Current = true, explicit
	return h.session.probe.Evidence(decision)
}

func (h *goIncomingOwner) Run(ctx context.Context, ingress *GatewayIngress, peer *rtcwire.Peer) error {
	if h.session == nil || h.declined.Load() != nil {
		return ErrUnverifiedPickup
	}
	return h.session.Run(ctx, ingress, peer)
}
func (h *goIncomingOwner) Close() error {
	h.once.Do(func() {
		if h.session != nil {
			h.closeErr = h.session.Close()
			return
		}
		h.closeErr = partialGoOutgoing{room: h.room, video: h.video}.Close()
	})
	return h.closeErr
}

func (r *GoProfileRuntime) Backend() CallLoop {
	return CallLoop{Outgoing: r.OutgoingHooks(), Incoming: r.IncomingHooks()}
}
