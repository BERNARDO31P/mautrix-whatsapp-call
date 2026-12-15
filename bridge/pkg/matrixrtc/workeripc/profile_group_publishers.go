//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

// ProfiledGroupChild supplies an already-owned child membership and the
// separate authenticated observer operating as that device, not as controller.
type ProfiledGroupChild struct {
	Room     *JoinedGoRoom
	Feed     *prepared.DeviceGroupFeed
	Gate     *admission.GroupGate
	Register RegisterGoMedia
}

// ProfiledGroupController owns the original human uplink and original
// controller identity. All device inboxes register before any distributes
// a replacement media key. The connected owner adopts only the new scope.
type ProfiledGroupController struct {
	Room       *JoinedGoRoom
	Feed       *prepared.DeviceGroupFeed
	Original   AdmittedGoMedia
	Quiesced   func(context.Context) error
	Register   RegisterGoMedia
	BindUplink func(task, lifetime context.Context, media AdmittedGoMedia, controller *groupControllerRecovery) (stop func() error, err error)
	Opened     func()
}

// ProfiledGroupSetup begins only after the connected owner quiesced the
// aggregate and independently captured the same admitted topology from
// its own controller and all its children's local views.
type ProfiledGroupSetup struct {
	Request, Proposal rtcwire.Message
	Controller        *admission.GroupGate
	Owner             ProfiledGroupController
	Children          map[string]ProfiledGroupChild
	Current           func() bool
	FeedbackPeer      *rtcwire.Peer
	FFmpeg            string
	Bitrate           int
}

type profiledGroupChildren struct {
	ctx         context.Context
	stop        context.CancelFunc
	lifetime    context.Context
	children    map[string]ProfiledGroupChild
	publishers  map[string]GroupPublisher
	wg          sync.WaitGroup
	repairSlots chan struct{}
	once        sync.Once
	failed      atomic.Bool
	err         error
	stopUplink  func() error
	controller  *groupControllerRecovery
}

func (g *profiledGroupChildren) close() error {
	g.once.Do(func() {
		g.stop()
		if g.controller != nil {
			g.controller.room.controllerGroup.CompareAndSwap(g.controller, nil)
		}
		if g.stopUplink != nil {
			g.err = errors.Join(g.err, g.stopUplink())
		}
		for _, p := range g.publishers {
			g.err = errors.Join(g.err, p.Close())
		}
		g.wg.Wait()
		// Close all exact child memberships, not their controller. Work
		// runs concurrently within a single bound rather than accumulating
		// one timeout per ghost when the homeserver is unreachable.
		work, stop := context.WithTimeout(context.WithoutCancel(g.lifetime), 30*time.Second)
		defer stop()
		var join sync.WaitGroup
		errs := make(chan error, len(g.children))
		for _, child := range g.children {
			join.Go(func() {
				child.Feed.Close()
				errs <- child.Room.Close(work)
			})
		}
		join.Wait()
		close(errs)
		for e := range errs {
			g.err = errors.Join(g.err, e)
		}
	})
	return g.err
}

type groupKeyBarrier struct {
	needed  int32
	arrived atomic.Int32
	release chan struct{}
}

func (b *groupKeyBarrier) bind(ctx context.Context, register RegisterGoMedia) RegisterGoMedia {
	return func(m AdmittedGoMedia) (func(), error) {
		closeScope, e := register(m)
		if e != nil || closeScope == nil {
			return closeScope, errors.Join(ErrGroupPublication, e)
		}
		n := b.arrived.Add(1)
		if n > b.needed {
			return closeScope, ErrGroupPublication
		}
		if n == b.needed {
			close(b.release)
		}
		select {
		case <-ctx.Done():
			return closeScope, ctx.Err()
		case <-b.release:
			return closeScope, nil
		}
	}
}

// ActivateProfiledGroupChildren wires the controller and all child devices
// into one key exchange and media transaction for one
// independently approved per-person group epoch. It cannot itself authorize
// an aggregate -> group transition. The existing wire router sends READY
// only after this returns both a proof and exact lifecycle cleanup.
func ActivateProfiledGroupChildren(task, lifetime context.Context, c ProfiledGroupSetup) (AdmittedGroupPublications, func() error, error) {
	if task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil || c.Controller == nil || c.FeedbackPeer == nil ||
		c.Owner.Room == nil || c.Owner.Feed == nil || c.Owner.Original.Scope == nil || c.Owner.Quiesced == nil ||
		c.Owner.Register == nil || c.Owner.BindUplink == nil || c.Current == nil || !c.Current() || len(c.Children) == 0 || len(c.Children) > 32 || !c.Request.Group ||
		c.Request.GhostMXID != c.Request.BridgeBotMXID || c.Proposal.CallID != c.Request.CallID {
		return AdmittedGroupPublications{}, nil, ErrGroupPublication
	}
	life, stop := context.WithCancel(lifetime)
	g := &profiledGroupChildren{ctx: life, stop: stop, lifetime: lifetime,
		children: make(map[string]ProfiledGroupChild, len(c.Children)), publishers: make(map[string]GroupPublisher, len(c.Children)),
		repairSlots: make(chan struct{}, groupRecoveryConcurrency)}
	publishers := g.publishers
	sources := make(map[string][]rtcwire.ParticipantBinding, len(c.Children))
	for _, b := range c.Proposal.ParticipantBindings {
		sources[b.GhostMXID] = append(sources[b.GhostMXID], b)
	}
	for ghost, child := range c.Children {
		g.children[ghost] = child
	}
	ready := c.Proposal
	ready.Type = "matrix_participant_ready"
	if !rtcwire.MatchesParticipantReady(c.Proposal, ready) {
		return AdmittedGroupPublications{}, g.close, ErrGroupPublication
	}
	for _, child := range g.children {
		if child.Room == nil || child.Feed == nil {
			return AdmittedGroupPublications{}, g.close, ErrGroupPublication
		}
	}
	if len(sources) != len(g.children) || !c.Owner.Room.Live() || !c.Owner.Feed.Owns(c.Owner.Room.profile, c.Controller) ||
		c.Owner.Room.receipt.Owner.User != c.Request.GhostMXID || c.Owner.Room.receipt.Owner.Room != c.Request.RoomID ||
		c.Owner.Room.receipt.Owner.Slot != c.Request.SlotID {
		return AdmittedGroupPublications{}, g.close, ErrGroupPublication
	}
	// The controller cannot stand in for another observer.
	usedGate := map[*admission.GroupGate]bool{c.Controller: true}
	usedRoom := map[*JoinedGoRoom]bool{c.Owner.Room: true}
	plans := make(map[string]admission.CallMediaPlan, len(g.children))
	for ghost, child := range g.children {
		room, pinned := child.Room, child.Gate
		if !room.Live() || !child.Feed.Owns(room.profile, pinned) || pinned == nil || usedGate[pinned] || usedRoom[room] || child.Register == nil ||
			room.receipt.Owner.User != ghost || room.receipt.Owner.Room != c.Request.RoomID || room.receipt.Owner.Slot != c.Request.SlotID ||
			len(sources[ghost]) == 0 || !pinned.MatchesCall(c.Request.CallID, c.Request.RoomID, c.Request.SlotID, c.Request.GhostMXID,
			c.Request.ExpectedUserMXID, room.receipt.Format, c.Proposal.Generation, len(c.Proposal.ParticipantBindings)) {
			return AdmittedGroupPublications{}, g.close, ErrGroupPublication
		}
		for _, source := range sources[ghost] {
			original, one := c.Controller.AuthorizeProvider(c.Proposal.Generation, source.ParticipantID, source.Device, time.Now())
			local, two := pinned.AuthorizeProvider(c.Proposal.Generation, source.ParticipantID, source.Device, time.Now())
			if !one || !two || original != local || local.Peer != room.LocalPeer() {
				return AdmittedGroupPublications{}, g.close, ErrGroupPublication
			}
		}
		plan, e := pinned.PinLocalSender(c.Proposal.Generation, room.LocalPeer())
		if e != nil {
			return AdmittedGroupPublications{}, g.close, e
		}
		plans[ghost] = plan
		usedGate[pinned], usedRoom[room] = true, true
	}
	// Signalling admission and physical readiness are different proofs.
	// Do not use either closure as handover.ownsController's callback:
	// the prepared observers already depend on controller ownership.
	matrixCurrent := func() bool {
		if life.Err() != nil || g.failed.Load() || !c.Current() || !c.Owner.Feed.Live() ||
			!c.Controller.Live(c.Proposal.Generation, time.Now()) {
			return false
		}
		for _, child := range g.children {
			if !child.Feed.Live() || !child.Gate.Live(c.Proposal.Generation, time.Now()) {
				return false
			}
		}
		return true
	}
	var opened atomic.Pointer[groupHandoverState]
	fence := c.Owner.Room.plan.handover
	providerOpen := func() bool {
		pinned := opened.Load()
		return fence != nil && pinned != nil && fence.current.Load() == pinned && fence.check(pinned)
	}
	fit := func() bool {
		if !matrixCurrent() || !c.Owner.Room.Live() {
			return false
		}
		for _, child := range g.children {
			if !child.Room.Live() {
				return false
			}
		}
		return true
	}
	setup, cancel := context.WithCancel(task)
	defer cancel()
	stopSetup := context.AfterFunc(life, cancel)
	defer stopSetup()
	barrier := groupKeyBarrier{needed: int32(len(g.children) + 1), release: make(chan struct{})}
	type joined struct {
		ghost string
		media AdmittedGoMedia
		err   error
	}
	result := make(chan joined, len(g.children))
	controller := make(chan joined, 1)
	go func() {
		m, e := c.Owner.Room.RebindControllerGroupKeys(setup, c.Request, c.Proposal, c.Owner.Original,
			c.Owner.Feed, c.Controller, c.Owner.Quiesced, barrier.bind(setup, c.Owner.Register))
		if e != nil {
			cancel()
		}
		controller <- joined{media: m, err: e}
	}()
	for ghost, child := range g.children {
		go func() {
			media, e := child.Room.ActivateMediaKeys(setup, plans[ghost], 0, barrier.bind(setup, child.Register))
			if e != nil {
				cancel()
			}
			result <- joined{ghost, media, e}
		}()
	}
	keys := make(map[string]AdmittedGoMedia, len(g.children))
	var activationErr error
	for range g.children {
		n := <-result
		activationErr = errors.Join(activationErr, n.err)
		keys[n.ghost] = n.media
	}
	local := <-controller
	activationErr = errors.Join(activationErr, local.err)
	if activationErr != nil || setup.Err() != nil || !fit() || local.media.Current == nil || !local.media.Current() {
		return AdmittedGroupPublications{}, g.close, errors.Join(ErrGroupPublication, activationErr, setup.Err())
	}
	childrenRecoverable := func() bool {
		for _, child := range g.children {
			if !child.Room.Live() && (!child.Room.membershipLive() || !child.Room.ownedPhysicalSFU().RecoveryEligible()) {
				return false
			}
		}
		return true
	}
	controllerProof := &groupControllerRecovery{
		room: c.Owner.Room, original: local.media, children: childrenRecoverable,
		current: func() bool {
			return providerOpen() && matrixCurrent() && local.media.matrixCurrent != nil && local.media.matrixCurrent()
		},
	}
	controllerProof.media.Store(&local.media)
	if !c.Owner.Room.controllerGroup.CompareAndSwap(nil, controllerProof) {
		return AdmittedGroupPublications{}, g.close, ErrGroupPublication
	}
	g.controller = controllerProof
	var e error
	g.stopUplink, e = c.Owner.BindUplink(setup, life, local.media, controllerProof)
	if e != nil || g.stopUplink == nil || !fit() || !local.media.Current() {
		return AdmittedGroupPublications{}, g.close, errors.Join(ErrGroupPublication, e)
	}
	binary := c.FFmpeg
	if binary == "" {
		binary = "ffmpeg"
	}
	bitrate := c.Bitrate
	if bitrate == 0 {
		bitrate = 32000
	}
	// Initial admission requires all media rooms. After the exact provider
	// open, affected physical publishers recover behind their own fences.
	// A terminal room loss or changed Matrix roster still ends the epoch.
	groupCurrent := func() bool {
		if !providerOpen() {
			return fit() && local.media.Current()
		}
		return controllerProof.current() && childrenRecoverable() &&
			(controllerProof.senderCurrent() || c.Owner.Room.groupTransportOwnerLive())
	}
	type childPublication struct {
		slot      *groupTransportPublisher
		physical  *sfuroom.Room
		publisher *ghostPublisher
		build     func(*sfuroom.Room, AdmittedGoMedia) (*ghostPublisher, error)
		authority *groupChildAuthority
	}
	active := make(map[string]childPublication, len(g.children))
	for ghost, child := range g.children {
		physical := child.Room.primarySFU()
		media := keys[ghost]
		if physical == nil || !media.Current() {
			return AdmittedGroupPublications{}, g.close, ErrGroupPublication
		}
		build := func(room *sfuroom.Room, admitted AdmittedGoMedia) (*ghostPublisher, error) {
			p, err := NewPinnedGroupPublisher(life, PinnedGroupPublisherConfig{CallID: c.Request.CallID, Generation: c.Proposal.Generation,
				Member: admitted.Local, Sources: slices.Clone(sources[ghost]), Room: room, Keys: admitted.Scope, FFmpeg: binary, Bitrate: bitrate,
				Current: func() bool { return groupCurrent() && admitted.Current() }, FeedbackPeer: c.FeedbackPeer})
			if err != nil {
				return nil, err
			}
			publisher, ok := p.(*ghostPublisher)
			if !ok {
				return nil, errors.Join(ErrGroupPublication, p.Close())
			}
			return publisher, nil
		}
		p, err := build(physical, media)
		if err != nil {
			return AdmittedGroupPublications{}, g.close, err
		}
		slot := newGroupTransportPublisherGuarded(p, physical.Usable)
		publishers[ghost] = slot
		authority := &groupChildAuthority{
			original: media, ready: groupCurrent,
			// The replacement SFU invokes this proof from Usable. It
			// must never inspect that same physical room, directly or
			// through the group-wide physical readiness check.
			current: func() bool {
				return providerOpen() && matrixCurrent()
			},
		}
		active[ghost] = childPublication{slot, physical, p, build, authority}
	}
	admitted, e := BindVerifiedGroupPublishers(c.Request, c.Proposal, c.Controller, publishers, groupCurrent)
	if e != nil {
		return AdmittedGroupPublications{}, g.close, e
	}
	// The controller ownership fence cannot depend on room.Live again, but
	// it must retire when an admitted child worker's lifecycle is lost.
	gateContinuity := admitted.continuity
	admitted.continuity = func() bool { return gateContinuity() && life.Err() == nil && !g.failed.Load() }
	admitted.retainControls = true
	admitted.opened = func() {
		if fence != nil {
			if exact := fence.current.Load(); exact.phase == groupActive && fence.check(exact) &&
				opened.CompareAndSwap(nil, exact) && c.Owner.Opened != nil {
				c.Owner.Opened()
			}
		}
	}
	for ghost, p := range active {
		room := g.children[ghost].Room
		g.wg.Go(func() {
			if lifecycleErr := runGroupChild(life, room, p.physical, p.publisher, p.slot, p.authority, g.repairSlots, p.build); lifecycleErr != nil && life.Err() == nil {
				g.failed.Store(true)
				g.stop()
			}
		})
	}
	return admitted, g.close, nil
}
