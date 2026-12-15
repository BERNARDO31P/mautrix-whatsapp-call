//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

var ErrJoinedGoRoom = errors.New("Go MatrixRTC room did not finish its owned join")

type peerReceiveLink struct {
	target focus.Target
	room   *sfuroom.Room
	lease  *focus.TokenLease
}

type connectedGoRoom interface {
	Usable() bool
	Close()
}
type connectGoRoom func(context.Context, focus.JoinPermit, func() bool) (connectedGoRoom, error)

// primaryTransport couples one physical connection with its exact token lease.
// Readers capture the pointer; a later transport cannot revive their proof.
type primaryTransport struct {
	room  connectedGoRoom
	lease *focus.TokenLease
}

func (p *primaryTransport) usable() bool { return p != nil && p.room != nil && p.room.Usable() }
func (p *primaryTransport) close() {
	if p == nil {
		return
	}
	if p.room != nil {
		p.room.Close()
	}
	if p.lease != nil {
		p.lease.Close()
	}
}

// PreparedRoomPlan is supplied by a controller which already validated the
// intended Matrix room and local role. JoinedGoRoom opens an unpublished SFU
// connection; no call pickup or provider-derived media is enabled here.
type PreparedRoomPlan struct {
	Profile    *prepared.GoDeviceProfile
	Membership prepared.OwnedMembershipPlan
	Policy     focus.LocalPolicy
	Features   focus.Features
	handover   *groupHandoverFence
}

type JoinedGoRoom struct {
	profile         *prepared.GoDeviceProfile
	membership      *prepared.OwnedMembership
	plan            PreparedRoomPlan
	receipt         prepared.OwnedMembershipReceipt
	ctx             context.Context
	cancel          context.CancelFunc
	primary         atomic.Pointer[primaryTransport]
	receiveLinks    map[focus.Flow]peerReceiveLink
	closed          atomic.Bool
	activated       atomic.Bool
	mediaVersion    atomic.Uint64
	keyExpiry       atomic.Pointer[time.Time]
	keyWatching     atomic.Bool
	groupRebinding  atomic.Bool
	pairRecovery    atomic.Pointer[pairRecoveryAuthority]
	childRecovery   atomic.Pointer[groupChildAuthority]
	controllerGroup atomic.Pointer[groupControllerRecovery]
	keyIndex        uint8
	outbound        AdmittedGoMedia
	groupAnchor     AdmittedGoMedia
	mu              sync.Mutex
	scope           *mediakey.Scope
	release         func()
	heartbeat       chan error
}

// JoinPreparedRoom returns any partially owned room for exact cleanup.
// The caller must always keep the returned handle, even when error is set.
func JoinPreparedRoom(task, lifetime context.Context, plan PreparedRoomPlan) (*JoinedGoRoom, error) {
	return joinPreparedRoom(task, lifetime, plan, func(ctx context.Context, p focus.JoinPermit, current func() bool) (connectedGoRoom, error) {
		return sfuroom.Connect(ctx, p, current)
	})
}

func joinPreparedRoom(task, lifetime context.Context, plan PreparedRoomPlan, connect connectGoRoom) (*JoinedGoRoom, error) {
	if task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil || plan.Profile == nil || !plan.Profile.Live() || connect == nil {
		return nil, ErrJoinedGoRoom
	}
	life, cancel := context.WithCancel(lifetime)
	r := &JoinedGoRoom{profile: plan.Profile, plan: plan, ctx: life, cancel: cancel}
	member, e := r.profile.NewOwnedMembership(task, life, plan.Membership)
	r.membership = member
	if e != nil {
		cancel()
		return r, e
	}
	setup, stopTask := context.WithCancel(task)
	stopLife := context.AfterFunc(life, stopTask)
	defer func() { stopLife(); stopTask() }()
	r.receipt, e = member.Join(setup)
	if e != nil {
		cancel()
		return r, e
	}
	r.heartbeat = make(chan error, 1)
	go func() {
		err := member.Maintain(life)
		r.heartbeat <- err
		cancel()
	}()
	guard := func() bool { return life.Err() == nil && member.Live() }
	permit, lease, e := r.profile.FocusPermit(setup, r.receipt.Owner, plan.Membership.Target, plan.Policy, plan.Features, guard)
	if e != nil {
		cancel()
		return r, e
	}
	if !guard() {
		lease.Close()
		cancel()
		return r, ErrJoinedGoRoom
	}
	// The connector independently bounds its handshake; task cancellation
	// aborts setup without tying a successful room to the short-lived task.
	interrupt := context.AfterFunc(setup, cancel)
	room, e := connect(life, permit, guard)
	interrupt()
	r.primary.Store(&primaryTransport{room: room, lease: lease})
	if e != nil || setup.Err() != nil || !r.Live() {
		cancel()
		return r, errors.Join(ErrJoinedGoRoom, e, setup.Err())
	}
	return r, nil
}

func (r *JoinedGoRoom) membershipLive() bool {
	return r != nil && !r.closed.Load() && r.ctx.Err() == nil &&
		r.membership != nil && r.membership.Live()
}

func (r *JoinedGoRoom) Live() bool {
	return r.membershipLive() && r.primary.Load().usable()
}

func (r *JoinedGoRoom) primarySFU() *sfuroom.Room {
	if r == nil {
		return nil
	}
	p := r.primary.Load()
	if !p.usable() {
		return nil
	}
	sfu, _ := p.room.(*sfuroom.Room)
	return sfu
}

func (r *JoinedGoRoom) LocalPeer() admission.Peer {
	if r == nil {
		return admission.Peer{}
	}
	o := r.receipt.Owner
	return admission.Peer{User: o.User, Device: o.Device, Member: o.Member, JoinMS: r.receipt.CreatedMS}
}

func (r *JoinedGoRoom) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.closed.Store(true)
	r.cancel()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.release != nil {
		r.release()
		r.release = nil
	}
	if r.scope != nil {
		r.scope.Close()
		r.scope = nil
	}
	for flow, side := range r.receiveLinks {
		side.room.Close()
		side.lease.Close()
		delete(r.receiveLinks, flow)
	}
	r.primary.Swap(nil).close()
	if r.membership != nil {
		return r.membership.Close(ctx)
	}
	return nil
}

// AdmittedGoMedia is registered with the device's durable inbound key
// dispatcher before distributing local media keys. Current and its nonce
// belong to this activation, not to plaintext content or RTP metadata.
type AdmittedGoMedia struct {
	Scope      *mediakey.Scope
	Local      mediakey.Binding
	Peers      []mediakey.Binding
	Generation [16]byte
	Current    func() bool
	// receiverCurrent is only for authenticated peer key delivery; a
	// transport loss never gives its media consumers renewed authority.
	receiverCurrent func() bool
	matrixCurrent   func() bool
	devices         []admission.DeviceProof
	peerOffers      []json.RawMessage
}
type RegisterGoMedia func(AdmittedGoMedia) (func(), error)

const (
	mediaKeyDelay  = 5 * time.Second // preserve the native MSC4143 default
	mediaKeyMaxAge = 90 * time.Minute
)

// ActivateMediaKeys makes one fresh per-device sender key eligible only
// after distribution to all independently pinned peers and the existing
// activation delay. It never enables voice/video merely from SFU presence.
func (r *JoinedGoRoom) ActivateMediaKeys(ctx context.Context, plan admission.CallMediaPlan, index uint8, register RegisterGoMedia) (AdmittedGoMedia, error) {
	if !r.Live() || ctx == nil || ctx.Err() != nil {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.activated.CompareAndSwap(false, true) {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}
	return r.activateMediaKeysLocked(ctx, plan, index, register)
}

func (r *JoinedGoRoom) activateMediaKeysLocked(ctx context.Context, plan admission.CallMediaPlan, index uint8, register RegisterGoMedia) (AdmittedGoMedia, error) {
	admit := plan.Snapshot()
	if !r.Live() || ctx.Err() != nil || register == nil || !plan.Live() || admit.Room != r.receipt.Owner.Room || admit.Slot != r.receipt.Owner.Slot ||
		admit.Format != r.receipt.Format || admit.Local.Peer != r.LocalPeer() || len(admit.Peers) == 0 || len(admit.Peers) > 33 {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}
	pin := r.profile.Pin()
	if !admit.Local.Device.Confirmed || admit.Local.Device.SigningKey != pin.Signing || admit.Local.Device.IdentityKey != pin.Identity {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}
	version := r.mediaVersion.Add(1)
	if version == 0 {
		return AdmittedGoMedia{}, ErrJoinedGoRoom
	}
	activationTransport := r.primary.Load()
	matrixCurrent := func() bool {
		expires := r.keyExpiry.Load()
		return r.mediaVersion.Load() == version && r.membershipLive() && plan.Live() &&
			(expires == nil || time.Now().Before(*expires))
	}
	current := func() bool {
		return matrixCurrent() && r.primary.Load() == activationTransport && activationTransport.usable()
	}
	task, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	defer func() { stop(); cancel() }()
	binding := func(peer admission.Peer, epoch uint64) mediakey.Binding {
		kind := membership.Decrypted
		if admit.Format == membership.RoomState {
			kind = membership.Claimed
		}
		return mediakey.Binding{Room: admit.Room, Slot: admit.Slot, User: peer.User, Device: peer.Device, Member: peer.Member,
			Format: admit.Format, DeviceKind: kind, JoinEpoch: epoch, LegacyJoinedMS: peer.JoinMS}
	}
	local := binding(r.LocalPeer(), 1)
	scope, e := mediakey.NewScope(local, mediaKeyDelay, nil)
	if e != nil {
		return AdmittedGoMedia{}, e
	}
	r.scope = scope
	ok := false
	defer func() {
		if !ok {
			r.cancel()
			if r.release != nil {
				r.release()
				r.release = nil
			}
			scope.Close()
		}
	}()
	media := AdmittedGoMedia{Scope: scope, Local: local, Current: current, matrixCurrent: matrixCurrent,
		receiverCurrent: func() bool {
			recovery := r.pairRecovery.Load()
			child := r.childRecovery.Load()
			controller := r.controllerGroup.Load()
			return current() || recovery != nil && matrixCurrent() && recovery.current() ||
				child != nil && matrixCurrent() && child.current() && r.primary.Load().usable() ||
				controller != nil && controller.original.Scope == scope && matrixCurrent() && controller.current()
		},
	}
	if _, e = rand.Read(media.Generation[:]); e != nil {
		return AdmittedGoMedia{}, e
	}
	for i, m := range admit.Peers {
		b := binding(m.Peer, uint64(i+2))
		if e = scope.AdmitPeer(b); e != nil {
			return AdmittedGoMedia{}, e
		}
		media.Peers = append(media.Peers, b)
		media.devices = append(media.devices, m.Device)
	}
	// Keep internal exact binding list separate from the registration
	// callback's memory. Callers may keep the latter across room events.
	registration := media
	registration.Peers = append([]mediakey.Binding(nil), media.Peers...)
	registration.devices = append([]admission.DeviceProof(nil), media.devices...)
	r.release, e = register(registration)
	if e != nil || r.release == nil || !current() {
		return AdmittedGoMedia{}, errors.Join(ErrJoinedGoRoom, e)
	}
	started := time.Now()
	if e = r.distributeSenderKey(task, media, index, nil); e != nil {
		return AdmittedGoMedia{}, e
	}
	expires := started.Add(mediaKeyMaxAge)
	r.keyExpiry.Store(&expires)
	r.outbound = media
	r.outbound.Peers = append([]mediakey.Binding(nil), media.Peers...)
	r.outbound.devices = append([]admission.DeviceProof(nil), media.devices...)
	r.keyIndex = index
	ok = true
	return media, nil
}

// Ring sends the exact owned dialect’s scoped alert only while this device
// is the original sole joined call member.
func (r *JoinedGoRoom) Ring(ctx context.Context, gate *admission.Gate, target string, direct bool) (admission.RingInvite, error) {
	if !r.Live() || ctx == nil || ctx.Err() != nil {
		return admission.RingInvite{}, ErrJoinedGoRoom
	}
	permit, e := gate.BeginOwnedRing(r.LocalPeer(), target)
	if e != nil {
		return admission.RingInvite{}, e
	}
	event, e := r.membership.Notify(ctx, target, direct, func() bool { return r.Live() && permit.Current() })
	if e != nil {
		return admission.RingInvite{}, e
	}
	return permit.Acknowledge(event)
}
