//go:build goolm

package prepared

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/id"
)

type DevicePairFeedPlan struct {
	Config     admission.Config
	State      crypto.StateStore
	StableSync bool
	// A local independent account/subscription continuity constraint, not a
	// homeserver completeness claim. Never derive this from an empty page or
	// an agreement between legacy and MSC projections.
	Witness func() bool
}

type DevicePairFeed struct {
	gate     *admission.Gate
	profile  *GoDeviceProfile
	ctx      context.Context
	cancel   context.CancelFunc
	witness  func() bool
	expires  atomic.Pointer[time.Time]
	observer atomic.Pointer[pairRoomObservation]
	ready    chan struct{}
	done     chan struct{}
	err      error
}

// OpenPairFeed starts a single candidate: it never restarts a dead lease or
// skips an observed topology revision while a call is active.
func (p *GoDeviceProfile) OpenPairFeed(task, lifetime context.Context, plan DevicePairFeedPlan) (*DevicePairFeed, error) {
	if !p.Live() || task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil ||
		plan.Witness == nil || !plan.Witness() || plan.State == nil {
		return nil, ErrRoomViewUnavailable
	}
	conf := plan.Config
	pin := p.Pin()
	if conf.ControllerUser != pin.User || conf.ControllerDevice != pin.Device {
		return nil, ErrRoomViewUnavailable
	}
	gate, e := admission.New(conf)
	if e != nil {
		return nil, e
	}
	ctx, stop := context.WithCancel(lifetime)
	f := &DevicePairFeed{gate: gate, profile: p, ctx: ctx, cancel: stop, witness: plan.Witness, ready: make(chan struct{}), done: make(chan struct{})}
	go f.run(plan)
	select {
	case <-task.Done():
		f.Close()
		return nil, task.Err()
	case <-f.done:
		return nil, errors.Join(ErrRoomViewUnavailable, f.err)
	case <-f.ready:
		if !f.Live() {
			f.Close()
			return nil, ErrRoomViewUnavailable
		}
		return f, nil
	}
}

func (f *DevicePairFeed) rawLive() bool {
	if f.ctx.Err() != nil {
		return false
	}
	if !f.profile.Live() || !f.witness() {
		f.Close()
		return false
	}
	return true
}
func (f *DevicePairFeed) Live() bool {
	if f == nil || !f.rawLive() {
		return false
	}
	exp := f.expires.Load()
	return exp != nil && time.Now().Before(*exp)
}
func (f *DevicePairFeed) Gate() *admission.Gate {
	if f == nil {
		return nil
	}
	return f.gate
}
func (f *DevicePairFeed) Close() {
	if f != nil {
		f.cancel()
		f.gate.Invalidate()
	}
}

type pairRoomObservation struct{ source RoomObservation }

func (f *DevicePairFeed) ControlsAfter(since uint64) ([]ObservedRoomControl, uint64, error) {
	if !f.Live() {
		return nil, 0, ErrRoomViewUnavailable
	}
	o := f.observer.Load()
	if o == nil {
		return nil, 0, ErrRoomViewUnavailable
	}
	now := time.Now()
	return o.source.ControlsAfter(now, since, f.Live())
}

func (f *DevicePairFeed) run(plan DevicePairFeedPlan) {
	defer close(f.done)
	defer f.Close()
	c := plan.Config
	room := id.RoomID(c.Room)
	var seeded bool
	f.err = f.profile.RunGovernedRoomFeed(f.ctx, room, c.FeedEpoch, plan.StableSync, []string{c.RemoteUser}, f.rawLive,
		func(ctx context.Context, o RoomObservation) error {
			f.observer.Store(&pairRoomObservation{source: o})
			received := time.Now()
			snapshot, e := o.Snapshot(received, f.rawLive())
			if e != nil || !snapshot.JoinedUsers[c.ControllerUser] || !snapshot.JoinedUsers[c.RemoteUser] {
				return errors.Join(ErrRoomViewUnavailable, e)
			}
			// Exact feed revisions are reduced serially. Slow identity/crypto
			// I/O must not extend the previous independent lease.
			read, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
			defer cancel()
			var next admission.Views
			e = f.profile.WithOlm(read, plan.State, func(work context.Context, m *crypto.OlmMachine) error {
				v := ViewReader{Machine: m, Lease: profileLease(f.rawLive), Own: f.profile.Pin(), Room: room, Slot: c.Slot, Format: c.Format}
				var err error
				next, err = v.Project(work, snapshot, time.Now())
				return err
			})
			if e != nil || !f.rawLive() || !time.Now().Before(next.ExpiresAt) {
				return errors.Join(ErrRoomViewUnavailable, e)
			}
			if c.Format == membership.MSC && !next.SlotOpenForPerMemberCall {
				// An incoming request may own creation of an empty slot.
				if !c.Incoming || len(next.Primary) != 0 || len(next.Alternate) != 0 {
					return ErrRoomViewUnavailable
				}
			}
			if e = f.gate.Observe(next); e != nil {
				return e
			}
			exp := next.ExpiresAt
			f.expires.Store(&exp)
			if !seeded {
				seeded = true
				close(f.ready)
			}
			return nil
		})
}
