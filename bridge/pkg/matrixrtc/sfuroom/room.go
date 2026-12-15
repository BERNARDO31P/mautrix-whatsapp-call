//go:build livekit_pinned

// Package sfuroom binds the Go MatrixRTC transport to the reviewed LiveKit
// SDK with publication fences and exact Matrix participation checks.
package sfuroom

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
)

var ErrRoomBinding = errors.New("LiveKit room did not match current MatrixRTC participation")

type binding struct{ room, participant string }

func expectedIdentity(owner focus.Owner, flow focus.Flow) (binding, error) {
	switch flow {
	case focus.LegacyOpenID:
		return binding{owner.Room, mediakey.IdentityLegacy(owner.User, owner.Device)}, nil
	case focus.MSC4195:
		room, err := mediakey.RoomAliasMSC4195(owner.Room, owner.Slot)
		if err != nil {
			return binding{}, err
		}
		peer, err := mediakey.IdentityMSC4195(owner.User, owner.Member)
		return binding{room, peer}, err
	default:
		return binding{}, ErrRoomBinding
	}
}

type roomConnection interface {
	Join(context.Context, string, string) error
	Binding() binding
	Disconnect()
}

type liveKitConnection struct {
	*lksdk.Room
	egress *egressGate
	retire func(bool)
}

func (c liveKitConnection) Join(ctx context.Context, url, token string) error {
	return c.JoinWithContextAndToken(ctx, url, token, lksdk.WithAutoSubscribe(false), lksdk.WithPinnedSignallingURL(), lksdk.WithOwnerManagedRecovery(c.retire), lksdk.WithInterceptors([]interceptor.Factory{c.egress}), lksdk.WithIncludeDefaultInterceptors(true))
}
func (c liveKitConnection) Binding() binding { return binding{c.Name(), c.LocalParticipant.Identity()} }

type transportState uint32

const roomJoinBudget = 7 * time.Second

const (
	transportLive transportState = iota
	transportInterrupted
	transportTerminal
)

type Room struct {
	transport       roomConnection
	permit          focus.JoinPermit
	owner           focus.Owner
	flow            focus.Flow
	egress          *egressGate
	mediaMu         sync.Mutex
	published       map[MediaSource]*Publisher
	subscribed      map[string]*Subscription
	current         func() bool
	membership      func() bool // original Matrix lifetime, without retaining retired Rooms
	lifetime        context.Context
	cancel          context.CancelFunc
	once            sync.Once
	state           atomic.Uint32
	parent          context.Context
	done            chan struct{}
	recoveryStarted atomic.Bool
}

func (r *Room) transportLive() bool {
	return r != nil && r.lifetime != nil && r.lifetime.Err() == nil &&
		transportState(r.state.Load()) == transportLive
}

func (r *Room) Usable() bool {
	return r.transportLive() && r.current != nil && r.current() && r.permit.Current()
}

// RecoveryEligible is only a transport-loss witness, never permission to
// forward media. In particular a cancelled Matrix call or an expired focus
// lease cannot turn a retire notification into authority for rejoining.
func (r *Room) RecoveryEligible() bool {
	return r != nil && r.parent != nil && r.parent.Err() == nil &&
		r.current != nil && r.current() && r.permit.Current() &&
		transportState(r.state.Load()) == transportInterrupted
}

// TransportDone signals physical retirement, before the SDK has necessarily
// completed disconnect. Callers still need RecoveryEligible and RetryReplacement.
func (r *Room) TransportDone() <-chan struct{} {
	return r.lifetime.Done()
}

// WaitForRetiredTransport waits for the old SDK room's synchronous leave
// and invalidates the witness if Matrix admission was lost while waiting.
func (r *Room) WaitForRetiredTransport(ctx context.Context) bool {
	if ctx == nil || ctx.Err() != nil || !r.RecoveryEligible() {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-r.done:
		return ctx.Err() == nil && r.RecoveryEligible()
	}
}

func (r *Room) retire(retryable bool) {
	if retryable {
		r.state.CompareAndSwap(uint32(transportLive), uint32(transportInterrupted))
	} else {
		r.state.Store(uint32(transportTerminal))
	}
	r.cancel()
}

func (r *Room) Close() {
	if r == nil {
		return
	}
	r.state.Store(uint32(transportTerminal))
	r.disconnect()
}

func (r *Room) disconnect() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		if r.done != nil {
			defer close(r.done)
		}
		if r.egress != nil {
			r.egress.close()
		}
		if r.cancel != nil {
			r.cancel()
		}
		if r.transport != nil {
			r.transport.Disconnect()
		}
	})
}

// Connect installs an unsubscribed, unpublished Go room only after freshly
// acquired token, authenticated SFU room and participant all match the exact
// local participation. Cancel lifetime on any call generation or roster loss.
// SDK reconnect is not allowed to resume publication from an obsolete gate.
func Connect(lifetime context.Context, permit focus.JoinPermit, current func() bool) (*Room, error) {
	return connectRoom(lifetime, permit, current, pinnedConnection)
}

func pinnedConnection(retire func(bool), egress *egressGate) roomConnection {
	obsolete := func() { retire(false) }
	callbacks := lksdk.NewRoomCallback()
	callbacks.OnSignalReconnecting = obsolete
	callbacks.OnReconnecting = obsolete
	callbacks.OnReconnected = obsolete
	callbacks.OnRoomMoved = func(string, string) { obsolete() }
	callbacks.OnDisconnected = obsolete
	return liveKitConnection{Room: lksdk.NewRoom(callbacks), egress: egress, retire: retire}
}

type connectionFactory func(func(bool), *egressGate) roomConnection

// PrepareReplacement opens a distinct unpublished transport. The caller
// still owns membership and must revalidate peers and encrypted publications
// before granting the replacement any forwarding authority.
func (r *Room) PrepareReplacement(task context.Context, permit focus.JoinPermit, matrixCurrent func() bool) (*Room, error) {
	return r.prepareReplacement(task, permit, matrixCurrent, pinnedConnection)
}

func (r *Room) prepareReplacement(task context.Context, permit focus.JoinPermit, matrixCurrent func() bool, newConnection connectionFactory) (*Room, error) {
	if !r.RecoveryEligible() || matrixCurrent == nil || !matrixCurrent() ||
		task == nil || task.Err() != nil || !permit.Replaces(r.permit) ||
		!r.recoveryStarted.CompareAndSwap(false, true) {
		return nil, ErrRoomBinding
	}
	return r.connectReplacement(task, permit, matrixCurrent, newConnection, false)
}

func (r *Room) connectReplacement(task context.Context, permit focus.JoinPermit, matrixCurrent func() bool, newConnection connectionFactory, membershipBound bool) (*Room, error) {
	setup, stop := context.WithTimeout(task, roomJoinBudget)
	defer stop()
	// The new room keeps the original exact membership lifetime. Do not
	// inherit the retired SDK room's cancelled transport context.
	current := func() bool { return r.RecoveryEligible() && matrixCurrent() }
	if !current() || !permit.Replaces(r.permit) || !r.WaitForRetiredTransport(setup) {
		return nil, ErrRoomBinding
	}
	// The candidate must remain valid after the old transport is closed by
	// the installer. Bind its long-lived authority to Matrix, not the witness.
	membership := r.membership
	bound := func() bool { return membership() && matrixCurrent() }
	if membershipBound {
		bound = membership
	}
	next, err := connectBoundedRoom(setup, r.parent, permit, bound, newConnection)
	if err != nil {
		return nil, err
	}
	if setup.Err() != nil || !r.RecoveryEligible() || !current() {
		next.Close()
		return nil, ErrRoomBinding
	}
	next.membership = membership
	return next, nil
}

func connectRoom(lifetime context.Context, permit focus.JoinPermit, current func() bool, newConnection connectionFactory) (*Room, error) {
	return connectBoundedRoom(lifetime, lifetime, permit, current, newConnection)
}

func connectBoundedRoom(task, lifetime context.Context, permit focus.JoinPermit, current func() bool, newConnection connectionFactory) (*Room, error) {
	if task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil || current == nil || !current() || newConnection == nil {
		return nil, ErrRoomBinding
	}
	token, owner, flow, err := permit.Credentials()
	if err != nil {
		return nil, err
	}
	wanted, err := expectedIdentity(owner, flow)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(lifetime)
	r := &Room{permit: permit, owner: owner, flow: flow, egress: &egressGate{}, current: current, membership: current, parent: lifetime, lifetime: life, cancel: cancel, done: make(chan struct{})}
	r.transport = newConnection(r.retire, r.egress)
	if r.transport == nil {
		cancel()
		return nil, ErrRoomBinding
	}
	ctx, stop := context.WithTimeout(task, roomJoinBudget)
	defer stop()
	stopOnRetire := context.AfterFunc(life, stop)
	defer stopOnRetire()
	if !r.Usable() {
		r.Close()
		return nil, ErrRoomBinding
	}
	if err = r.transport.Join(ctx, token.URL, token.JWT); err != nil {
		r.Close()
		// The SDK error may include remote response text; do not expose it.
		if lifetime.Err() == nil && current() && retryableJoinError(err) {
			return nil, errRetryableJoin
		}
		return nil, ErrRoomBinding
	}
	if ctx.Err() != nil || !r.Usable() || r.transport.Binding() != wanted {
		r.Close()
		return nil, ErrRoomBinding
	}
	// Disconnect outside SDK callbacks, which can run under an SDK lock.
	go func() { <-life.Done(); r.disconnect() }()
	return r, nil
}
