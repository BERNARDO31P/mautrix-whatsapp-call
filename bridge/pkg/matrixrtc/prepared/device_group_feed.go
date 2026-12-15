//go:build goolm

package prepared

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/id"
)

type DeviceGroupFeedPlan struct {
	Room, Slot       string
	Format           membership.Format
	Epoch            uint64
	SelectedUsers    []string
	State            crypto.StateStore
	StableSync       bool
	Witness          func() bool
	LocalReplacement *LocalStickyReplacement
	LocalDepartures  []*LocalStickyDeparture
}

// DeviceGroupFeed is one controller/child profile's own observation. Its
// selected room users are not an authoritative server RTC roster.
type DeviceGroupFeed struct {
	ctx           context.Context
	stop          context.CancelFunc
	device        *GoDeviceProfile
	config        DeviceGroupFeedPlan
	mu            sync.Mutex
	seen          admission.Views
	joined        map[string]bool
	gate          *admission.GroupGate
	retreat       *admission.GroupRetirement
	dead, pending bool
	ready         chan struct{}
	done          chan struct{}
	err           error
}

func (p *GoDeviceProfile) OpenGroupFeed(task, lifetime context.Context, g DeviceGroupFeedPlan) (*DeviceGroupFeed, error) {
	if !p.Live() || task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil || g.Witness == nil || !g.Witness() || g.State == nil ||
		g.Room == "" || g.Slot == "" || g.Epoch == 0 || (g.Format != membership.MSC && g.Format != membership.RoomState) {
		return nil, ErrRoomViewUnavailable
	}
	users, e := focus.CanonicalRoomMembers(g.SelectedUsers)
	if e != nil || len(users) < 3 || !slices.Contains(users, p.Pin().User) {
		return nil, ErrRoomViewUnavailable
	}
	if len(g.LocalDepartures) > 32 {
		return nil, ErrRoomViewUnavailable
	}
	g.SelectedUsers = users
	g.LocalDepartures = slices.Clone(g.LocalDepartures)
	ctx, stop := context.WithCancel(lifetime)
	f := &DeviceGroupFeed{ctx: ctx, stop: stop, device: p, config: g, ready: make(chan struct{}), done: make(chan struct{})}
	go f.run()
	select {
	case <-task.Done():
		f.Close()
		return nil, task.Err()
	case <-f.done:
		return nil, errors.Join(ErrRoomViewUnavailable, f.err)
	case <-f.ready:
		if task.Err() != nil || !f.current() {
			f.Close()
			return nil, ErrRoomViewUnavailable
		}
		return f, nil
	}
}

func (f *DeviceGroupFeed) current() bool {
	return f != nil && f.ctx.Err() == nil && f.device.Live() && f.config.Witness()
}
func (f *DeviceGroupFeed) Close() {
	if f == nil {
		return
	}
	f.stop()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dead = true
	if f.gate != nil {
		f.gate.Revoke()
	}
	if f.retreat != nil {
		f.retreat.Revoke()
	}
}
func (f *DeviceGroupFeed) run() {
	defer close(f.done)
	defer f.Close()
	g := f.config
	f.err = f.device.RunGovernedRoomFeed(f.ctx, id.RoomID(g.Room), g.Epoch, g.StableSync, g.SelectedUsers, f.current,
		func(ctx context.Context, o RoomObservation) error {
			s, e := o.Snapshot(time.Now(), f.current())
			if e != nil {
				return e
			}
			for _, user := range g.SelectedUsers {
				if !s.JoinedUsers[user] {
					return ErrRoomViewUnavailable
				}
			}
			task, stop := context.WithTimeout(ctx, 2500*time.Millisecond)
			defer stop()
			var view admission.Views
			for {
				e = f.device.WithOlm(task, g.State, func(ctx context.Context, m *crypto.OlmMachine) error {
					v := ViewReader{Machine: m, Lease: profileLease(f.current), Own: f.device.Pin(), Room: id.RoomID(g.Room), Slot: g.Slot, Format: g.Format,
						localReplacement: g.LocalReplacement, localDepartures: g.LocalDepartures}
					var e error
					view, e = v.Project(ctx, s, time.Now())
					return e
				})
				if e == nil || !f.mayAwaitStickyKey(e) || !f.current() {
					break
				}
				// Retry this exact revision without holding the crypto
				// owner. The independent to-device inbox may commit its
				// direct key after room SSS delivered the encrypted event.
				select {
				case <-task.Done():
				case <-time.After(25 * time.Millisecond):
					continue
				}
				break
			}
			if e != nil || !f.current() {
				return errors.Join(ErrRoomViewUnavailable, e)
			}
			return f.observe(view, s.JoinedUsers, time.Now())
		})
}

func (f *DeviceGroupFeed) mayAwaitStickyKey(e error) bool {
	if !errors.Is(e, errStickyRoomKeyNotArrived) {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	// Once authorized, loss/unreadability revokes the scope immediately.
	if f.gate != nil || f.retreat != nil {
		f.dead = true
		if f.gate != nil {
			f.gate.Revoke()
		}
		if f.retreat != nil {
			f.retreat.Revoke()
		}
		return false
	}
	if f.dead {
		return false
	}
	f.pending = true
	return true
}

func (f *DeviceGroupFeed) observe(v admission.Views, joined map[string]bool, now time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead || v.Epoch != f.config.Epoch || v.Revision <= f.seen.Revision {
		return ErrRoomViewUnavailable
	}
	if f.retreat != nil {
		if e := f.retreat.Observe(v, joined, now); e != nil {
			f.dead = true
			f.retreat.Revoke()
			return e
		}
	} else if f.gate != nil {
		if e := f.gate.Observe(v, joined, now); e != nil {
			f.dead = true
			f.gate.Revoke()
			return e
		}
	}
	first := f.seen.Revision == 0
	f.seen, f.joined, f.pending = v, maps.Clone(joined), false
	if first {
		close(f.ready)
	}
	return nil
}

// Capture only mints one group admission per local device feed generation.
// Missing joins during setup may catch up; a bound scope never recaptures.
func (f *DeviceGroupFeed) Capture(g admission.GroupConfig) (*admission.GroupGate, error) {
	if !f.current() {
		return nil, ErrRoomViewUnavailable
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead || f.pending || f.gate != nil || f.retreat != nil || g.FeedEpoch != f.config.Epoch || g.Room != f.config.Room || g.Slot != f.config.Slot || g.Format != f.config.Format {
		return nil, ErrRoomViewUnavailable
	}
	parts := make(map[string]admission.DeviceProof, len(g.Ghosts)+2)
	parts[g.Human.Peer.User], parts[g.Controller.Peer.User] = g.Human.Device, g.Controller.Device
	for _, b := range g.Ghosts {
		parts[b.Ghost.Peer.User] = b.Ghost.Device
	}
	if len(parts) != len(f.config.SelectedUsers) {
		return nil, admission.ErrTopology
	}
	for _, u := range f.config.SelectedUsers {
		if _, ok := parts[u]; !ok {
			return nil, admission.ErrTopology
		}
	}
	own := f.device.Pin()
	ours := parts[own.User]
	if !ours.Confirmed || ours.Device != own.Device || ours.SigningKey != own.Signing || ours.IdentityKey != own.Identity {
		return nil, admission.ErrDevice
	}
	gate, e := admission.CaptureGroup(g, f.seen, f.joined, time.Now())
	if e != nil {
		return nil, e
	}
	f.gate = gate
	return gate, nil
}

// BeginProviderRetirement transfers the active observed generation to a
// bounded no-media reducer before any child leaves. It never repins a feed
// that has already become unreadable, lost its witness, or gone stale.
func (f *DeviceGroupFeed) BeginProviderRetirement(epoch uint64, gate *admission.GroupGate) (*admission.GroupRetirement, error) {
	if f == nil || gate == nil || !f.current() {
		return nil, ErrRoomViewUnavailable
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead || f.pending || f.retreat != nil || f.gate != gate || !f.current() {
		return nil, ErrRoomViewUnavailable
	}
	retreat, e := gate.BeginRetirement(epoch, time.Now())
	if e != nil {
		return nil, e
	}
	f.gate, f.retreat = nil, retreat
	return retreat, nil
}

func (f *DeviceGroupFeed) Live() bool {
	if !f.current() {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.dead && !f.pending && f.seen.Revision != 0 && time.Now().Before(f.seen.ExpiresAt)
}

// Owns ensures a worker cannot pair another device's valid roster capability
// with an unrelated local feed during a child publisher transition.
func (f *DeviceGroupFeed) Owns(device *GoDeviceProfile, gate *admission.GroupGate) bool {
	if device == nil || gate == nil || !f.current() || f.device != device {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.dead && f.gate == gate && time.Now().Before(f.seen.ExpiresAt)
}
