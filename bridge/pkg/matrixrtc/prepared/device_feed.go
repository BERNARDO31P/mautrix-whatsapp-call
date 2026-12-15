//go:build goolm

package prepared

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/inbox"
	"maunium.net/go/mautrix/id"
)

var ErrOwnedDeviceFeed = errors.New("Go MatrixRTC device already has an inbox owner or its lease ended")

var ownedInboxFeeds sync.Map // DeviceInboxIdentity -> *DeviceInboxPump

// DeviceInboxPump assembles the exact authenticated receiver, on-disk
// delivery journal and durable media/room key consumer for a live Go profile.
// Hold the object across retryable Step errors so a committed but not yet
// acknowledged current media receipt keeps its same local staging state.
type DeviceInboxPump struct {
	identity focus.DeviceInboxIdentity
	ctx      context.Context
	cancel   context.CancelFunc
	reader   *focus.VerifiedDeviceInbox
	journal  *inbox.Inbox
	consumer *SQLRoomKeyInbox
	stable   bool
	once     sync.Once
	closeErr error
}

// OpenDeviceFeed binds one private journal to this authorized device. The
// caller must still hold the exclusive cross-process identity lease for the
// device and choose the stable/unstable sync API from explicit discovery.
func (p *GoDeviceProfile) OpenDeviceFeed(setup, lifetime context.Context, directory string, stable bool, resolver RoomKeyResolver, retired func([16]byte) bool) (*DeviceInboxPump, error) {
	if !p.Live() || setup == nil || setup.Err() != nil || lifetime == nil || lifetime.Err() != nil ||
		!filepath.IsAbs(directory) || resolver == nil {
		return nil, ErrOwnedDeviceFeed
	}
	ctx, cancel := context.WithCancel(lifetime)
	active := func() bool { return ctx.Err() == nil && p.Live() }
	reader, e := p.auth.OpenVerifiedDeviceInbox(setup, p.pin.User, p.pin.Device, active)
	if e != nil {
		cancel()
		return nil, e
	}
	identity := reader.DeviceIdentity()
	handle := &DeviceInboxPump{identity: identity, ctx: ctx, cancel: cancel, reader: reader, stable: stable}
	if _, loaded := ownedInboxFeeds.LoadOrStore(identity, handle); loaded {
		cancel()
		return nil, ErrOwnedDeviceFeed
	}
	ok := false
	defer func() {
		if !ok {
			_ = handle.Close()
		}
	}()
	handle.consumer, e = OpenSQLRTCInbox(setup, p.cfg.DB, p.cfg.Owner, p.cfg.AccountID, p.cfg.PickleKey, p.pin, profileLease(active), resolver, retired)
	if e != nil {
		return nil, e
	}
	handle.journal, e = inbox.Open(directory, inbox.Scope{Homeserver: identity.Homeserver, User: identity.User, Device: identity.Device}, active)
	if e != nil {
		return nil, e
	}
	if !active() || setup.Err() != nil {
		return nil, ErrOwnedDeviceFeed
	}
	ok = true
	return handle, nil
}

// Step acknowledges at most one verified sync page. Unknown events or
// unsettled crypto return an error and cannot advance the device cursor.
func (p *DeviceInboxPump) Step(ctx context.Context, wait time.Duration) error {
	return p.step(ctx, wait, nil)
}

// StepWithDeferral permits a dedicated RTC worker to durably retain ciphertext
// that has no current route. Replay still uses the scope-checked consumer.
func (p *DeviceInboxPump) StepWithDeferral(ctx context.Context, wait time.Duration, policy inbox.Deferral) error {
	return p.step(ctx, wait, &policy)
}

func (p *DeviceInboxPump) step(ctx context.Context, wait time.Duration, policy *inbox.Deferral) error {
	if p == nil || p.ctx.Err() != nil || ctx == nil || ctx.Err() != nil || p.journal == nil || p.consumer == nil {
		return ErrOwnedDeviceFeed
	}
	control, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(p.ctx, cancel)
	defer func() { stop(); cancel() }()
	if p.ctx.Err() != nil {
		return ErrOwnedDeviceFeed
	}
	if policy != nil {
		return p.journal.StepWithDeferral(control, p.reader, p.stable, wait, p.consumer.Apply, *policy)
	}
	return p.journal.Step(control, p.reader, p.stable, wait, p.consumer.Apply)
}

func (p *DeviceInboxPump) Close() error {
	if p == nil {
		return nil
	}
	p.once.Do(func() {
		p.cancel()
		if p.journal != nil {
			p.closeErr = p.journal.Close()
		}
		if p.consumer != nil {
			p.consumer.Close()
		}
		ownedInboxFeeds.CompareAndDelete(p.identity, p)
	})
	return p.closeErr
}

type verifiedRoomDeltaReader struct {
	auth    *focus.Authorization
	current func() bool
}

func (r verifiedRoomDeltaReader) ReadRoomDelta(ctx context.Context, req focus.RoomSyncRequest) (focus.RoomDelta, error) {
	return r.auth.ReadRoomDeltaIfCurrent(ctx, req, r.current)
}

type RoomObservation interface {
	Snapshot(time.Time, bool) (RoomSnapshot, error)
	ControlsAfter(time.Time, uint64, bool) ([]ObservedRoomControl, uint64, error)
}
type roomObservation struct{ feed *DeltaFeed }

func (r roomObservation) Snapshot(now time.Time, independentWitness bool) (RoomSnapshot, error) {
	return r.feed.Snapshot(now, independentWitness)
}

func (r roomObservation) ControlsAfter(now time.Time, revision uint64, independentWitness bool) ([]ObservedRoomControl, uint64, error) {
	return r.feed.ControlsAfter(now, revision, independentWitness)
}

// RunRoomFeed issues actual room sync with the same verified device but a
// separate connection ID and cursor. No snapshot or empty response from
// this helper is allowed to supply its own independent admission witness.
func (p *GoDeviceProfile) RunRoomFeed(ctx context.Context, room id.RoomID, epoch uint64, stable bool, current func() bool, attach func(RoomObservation) error) error {
	return p.RunRoomFeedForMembers(ctx, room, epoch, stable, nil, current, attach)
}

// RunRoomFeedForMembers adds only the independently approved user IDs
// required by the group's exact observed join topology.
func (p *GoDeviceProfile) RunRoomFeedForMembers(ctx context.Context, room id.RoomID, epoch uint64, stable bool, members []string, current func() bool, attach func(RoomObservation) error) error {
	return p.runRoomFeed(ctx, room, epoch, stable, members, current, attach, nil)
}

// RunGovernedRoomFeed consumes every applied revision before issuing another
// request. An independent witness is still needed for call admission.
func (p *GoDeviceProfile) RunGovernedRoomFeed(ctx context.Context, room id.RoomID, epoch uint64, stable bool, members []string, current func() bool, consume func(context.Context, RoomObservation) error) error {
	if consume == nil {
		return ErrRoomViewUnavailable
	}
	return p.runRoomFeed(ctx, room, epoch, stable, members, current, func(RoomObservation) error { return nil }, consume)
}

func (p *GoDeviceProfile) runRoomFeed(ctx context.Context, room id.RoomID, epoch uint64, stable bool, members []string, current func() bool, attach func(RoomObservation) error, consume func(context.Context, RoomObservation) error) error {

	if !p.Live() || ctx == nil || ctx.Err() != nil || current == nil || !current() || attach == nil {
		return ErrRoomViewUnavailable
	}
	active := func() bool { return p.Live() && current() && ctx.Err() == nil }
	if _, e := p.auth.OpenDeviceProvisioning(ctx, p.pin.User, p.pin.Device, active); e != nil {
		return e
	}
	feed, e := NewDeltaFeedForMembers(room, id.UserID(p.pin.User), epoch, members)
	if e != nil {
		return e
	}
	defer feed.Interrupt()
	if e = attach(roomObservation{feed}); e != nil {
		return e
	}
	var reduce func(context.Context) error
	if consume != nil {
		reduce = func(ctx context.Context) error { return consume(ctx, roomObservation{feed}) }
	}
	return feed.run(ctx, verifiedRoomDeltaReader{p.auth, active}, profileLease(active), stable, reduce)
}
