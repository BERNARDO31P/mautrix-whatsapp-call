//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"sort"
	"sync"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"maunium.net/go/mautrix/id"
)

type verifiedGroupProfile struct {
	runtime  *GoProfileRuntime
	device   admission.DeviceProof
	approval func() bool
	witness  func() bool
}

type verifiedGroupDirectory struct {
	ctx        context.Context
	cancel     context.CancelFunc
	req        rtcwire.Message
	profiles   map[string]verifiedGroupProfile
	recipients []admission.DeviceProof
	guards     []func() bool
	owner      func() bool
	reentry    bool
}

func proofForGroupProfile(p *prepared.GoDeviceProfile) admission.DeviceProof {
	pin := p.Pin()
	return admission.DeviceProof{User: pin.User, Device: pin.Device, Confirmed: true, SigningKey: pin.Signing, IdentityKey: pin.Identity}
}

func (d *verifiedGroupDirectory) live() bool {
	if d == nil || d.ctx.Err() != nil || d.owner == nil || !d.owner() {
		return false
	}
	for _, p := range d.profiles {
		if !p.runtime.Live() || !p.approval() || !p.witness() || proofForGroupProfile(p.runtime.config.Profile) != p.device {
			return false
		}
	}
	for _, g := range d.guards {
		if !g() {
			return false
		}
	}
	return true
}

// selectedGroupRecipients returns an immutable, stable order for exact room
// selector and Olm grants. Distinct Matrix identities may not share keys.
func selectedGroupRecipients(human, controller admission.DeviceProof, children map[string]admission.DeviceProof) ([]admission.DeviceProof, error) {
	if len(children) == 0 || len(children) > 32 {
		return nil, ErrIndependentGroupTransition
	}
	all := make([]admission.DeviceProof, 0, len(children)+2)
	all = append(all, human, controller)
	for u, p := range children {
		if u != p.User {
			return nil, ErrIndependentGroupTransition
		}
		all = append(all, p)
	}
	users := make(map[string]bool, len(all))
	sign := make(map[[32]byte]bool, len(all))
	curve := make(map[[32]byte]bool, len(all))
	for _, p := range all {
		if _, ok := addressFor(p); !ok || users[p.User] || sign[p.SigningKey] || curve[p.IdentityKey] {
			return nil, ErrIndependentGroupTransition
		}
		users[p.User], sign[p.SigningKey], curve[p.IdentityKey] = true, true, true
	}
	sort.Slice(all, func(i, j int) bool { return all[i].User < all[j].User })
	return all, nil
}

// openGroupDirectory is a preflight: it resolves already-running profiles
// and independently verifies each exact local device. It cannot use a
// foreign login or start/ring a child, even when included in the proposal.
func (r *GoProfileRegistry) openGroupDirectory(task, lifetime context.Context, room *JoinedGoRoom, req, proposal rtcwire.Message,
	original AdmittedGoMedia, controller GoBridgeRoomGrant, lookup func(context.Context, GroupPublisherPrincipal) (GroupPublisherApproval, error)) (*verifiedGroupDirectory, error) {
	if r == nil || task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil || room == nil || !room.Live() ||
		room.plan.handover == nil || !room.plan.handover.pairMedia() && !room.plan.handover.retiredPair() || len(original.devices) != 1 || len(original.Peers) != 1 ||
		original.devices[0].User != req.ExpectedUserMXID || original.devices[0].Device != controller.Route.Device ||
		original.Current == nil || room.plan.handover.pairMedia() && !original.Current() {
		return nil, ErrIndependentGroupTransition
	}
	approved, e := PreflightGroupPublisherApprovals(task, req, proposal, controller, lookup)
	if e != nil {
		return nil, e
	}
	life, cancel := context.WithCancel(lifetime)
	d := &verifiedGroupDirectory{ctx: life, cancel: cancel, req: req, reentry: room.plan.handover.retiredPair(), profiles: make(map[string]verifiedGroupProfile, len(approved)+1),
		owner: func() bool { return controller.Current() && room.plan.handover.ownsController() }}
	take := func(u string) *GoProfileRuntime {
		r.mu.RLock()
		defer r.mu.RUnlock()
		ent := r.entries[runtimeOwnerKey{req.LoginID, u}]
		if r.closed || ent == nil || !ent.runtime.Live() {
			return nil
		}
		return ent.runtime
	}
	control := take(req.GhostMXID)
	if control == nil || control.config.Profile != room.profile {
		cancel()
		return nil, ErrIndependentGroupUnavailable
	}
	controlWitness, e := control.inbox.AwaitWitness(task)
	if e != nil {
		cancel()
		return nil, errors.Join(ErrIndependentGroupUnavailable, e)
	}
	controlProof := proofForGroupProfile(room.profile)
	d.profiles[req.GhostMXID] = verifiedGroupProfile{control, controlProof, controller.Current, controlWitness}
	children := make(map[string]admission.DeviceProof, len(approved))
	for u, grant := range approved {
		child := take(u)
		if child == nil || child == control || child.config.Profile.Pin().Device != grant.Principal.MatrixDevice || !grant.Current() {
			cancel()
			return nil, ErrIndependentGroupUnavailable
		}
		witness, e := child.inbox.AwaitWitness(task)
		if e != nil {
			cancel()
			return nil, errors.Join(ErrIndependentGroupUnavailable, e)
		}
		proof := proofForGroupProfile(child.config.Profile)
		d.profiles[u] = verifiedGroupProfile{child, proof, grant.Current, witness}
		children[u] = proof
	}
	d.recipients, e = selectedGroupRecipients(original.devices[0], controlProof, children)
	if e != nil || !d.live() {
		cancel()
		return nil, errors.Join(ErrIndependentGroupTransition, e)
	}
	// Fresh, independently signed pins from the controller trust store are
	// compared to the same enrolled devices, before any child can join.
	observed := make([]admission.DeviceProof, 0, len(d.recipients)-1)
	for _, peer := range d.recipients {
		if peer.User != req.GhostMXID {
			observed = append(observed, peer)
		}
	}
	fresh, e := control.config.Profile.VerifyAndStoreGroupPeers(task, control.config.ValidatedDevices, observed, d.live)
	if e != nil || !d.live() || task.Err() != nil {
		cancel()
		return nil, errors.Join(ErrIndependentGroupUnavailable, e, task.Err())
	}
	for _, peer := range observed {
		d.guards = append(d.guards, control.watchPeer(life, controller.Route, control.config.ValidatedDevices, fresh[peer.User], d.owner))
	}
	return d, nil
}

type groupRoomRoutes struct {
	plans map[string]prepared.RoomRecipients
	once  sync.Once
	close []func()
}

func (s *groupRoomRoutes) closeRoutes() {
	s.once.Do(func() {
		for i := len(s.close) - 1; i >= 0; i-- {
			s.close[i]()
		}
	})
}

// reserveRoomRoutes imports only exact already-approved public pins, then
// sets all Olm routes before a child can send its encrypted membership.
// The controller's original human room permit stays bound to the existing
// call; adding a second route for it would make the Olm envelope ambiguous.
func (d *verifiedGroupDirectory) reserveRoomRoutes(task context.Context) (*groupRoomRoutes, error) {
	if task == nil || task.Err() != nil || !d.live() {
		return nil, ErrIndependentGroupTransition
	}
	stage := &groupRoomRoutes{plans: make(map[string]prepared.RoomRecipients, len(d.profiles))}
	type ready struct {
		user string
		plan prepared.RoomRecipients
		done []func()
		err  error
	}
	control, stop := context.WithCancel(task)
	defer stop()
	bound := make(chan struct{}, 4)
	out := make(chan ready, len(d.profiles))
	for user, member := range d.profiles {
		go func() {
			var result ready
			result.user = user
			defer func() { out <- result }()
			select {
			case bound <- struct{}{}:
				defer func() { <-bound }()
			case <-control.Done():
				result.err = control.Err()
				return
			}
			r := member.runtime
			p := prepared.RoomRecipients{Room: id.RoomID(d.req.RoomID), Current: d.live}
			for _, peer := range d.recipients {
				if peer.User != user {
					p.Approved = append(p.Approved, peer)
				}
			}
			if user != d.req.GhostMXID {
				if _, e := r.config.Profile.VerifyAndStoreGroupPeers(control, r.config.ValidatedDevices, p.Approved, d.live); e != nil {
					result.err = errors.Join(ErrIndependentGroupTransition, e)
					return
				}
			}
			for _, peer := range p.Approved {
				result.err = control.Err()
				if result.err != nil || !d.live() {
					result.err = errors.Join(ErrIndependentGroupTransition, result.err)
					return
				}
				if user == d.req.GhostMXID && peer.User == d.req.ExpectedUserMXID {
					continue
				}
				release, e := r.routes.RegisterRoom(prepared.RoomKeyPermit{Sender: peer, Room: p.Room, Current: d.live})
				if e != nil {
					result.err = e
					return
				}
				result.done = append(result.done, release)
			}
			result.plan = p
		}()
	}
	var result error
	for range d.profiles {
		next := <-out
		stage.close = append(stage.close, next.done...)
		if next.err != nil {
			result = errors.Join(result, next.err)
			stop()
		} else {
			stage.plans[next.user] = next.plan
		}
	}
	if result != nil || task.Err() != nil || !d.live() {
		stage.closeRoutes()
		return nil, errors.Join(ErrIndependentGroupTransition, result, task.Err())
	}
	return stage, nil
}
