//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/inbox"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
)

var ErrDeviceInboxOwner = errors.New("Go MatrixRTC device inbox has no fresh durable sync window")

type deviceStepper interface {
	Step(context.Context, time.Duration) error
	Close() error
}

type routedInboxStepper struct {
	*prepared.DeviceInboxPump
	policy inbox.Deferral
}

func (s routedInboxStepper) Step(ctx context.Context, wait time.Duration) error {
	return s.DeviceInboxPump.StepWithDeferral(ctx, wait, s.policy)
}

type inboxWindow struct {
	number  uint64
	expires time.Time
}

// GoDeviceInboxOwner keeps one durable account consumer. Recovery from a
// failed page starts a new local witness generation, never revives a call.
type GoDeviceInboxOwner struct {
	ctx       context.Context
	stop      context.CancelFunc
	device    deviceStepper
	current   func() bool
	window    atomic.Pointer[inboxWindow]
	changed   chan struct{}
	stopped   chan struct{}
	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

func OpenProfileInboxOwner(setup, lifetime context.Context, profile *prepared.GoDeviceProfile, directory string, stableSync bool, routes *GoDeviceKeyRoutes) (*GoDeviceInboxOwner, error) {
	if setup == nil || setup.Err() != nil || lifetime == nil || lifetime.Err() != nil || profile == nil || !profile.Live() {
		return nil, ErrDeviceInboxOwner
	}
	pump, e := OpenRoutedDeviceFeed(setup, lifetime, profile, directory, stableSync, routes)
	if e != nil {
		return nil, e
	}
	owner, e := openDeviceInboxOwner(lifetime, profile.Live, routedInboxStepper{pump, inbox.Deferral{
		WaitForRoute: func(err error) bool {
			return errors.Is(err, prepared.ErrRoomRoutePending) || errors.Is(err, prepared.ErrMediaRoutePending)
		},
		Candidate: routes.mayResolve,
	}})
	if e != nil {
		_ = pump.Close()
	}
	return owner, e
}

func openDeviceInboxOwner(lifetime context.Context, current func() bool, device deviceStepper) (*GoDeviceInboxOwner, error) {
	if lifetime == nil || lifetime.Err() != nil || current == nil || !current() || device == nil {
		return nil, ErrDeviceInboxOwner
	}
	ctx, stop := context.WithCancel(lifetime)
	d := &GoDeviceInboxOwner{ctx: ctx, stop: stop, device: device, current: current, changed: make(chan struct{}, 1), stopped: make(chan struct{})}
	go d.run()
	return d, nil
}
func (d *GoDeviceInboxOwner) wake() {
	select {
	case d.changed <- struct{}{}:
	default:
	}
}
func (d *GoDeviceInboxOwner) run() {
	defer close(d.stopped)
	defer func() { d.window.Store(nil); d.wake() }()
	var generation uint64
	var delay time.Duration
	for d.ctx.Err() == nil && !d.closed.Load() && d.current() {
		started := time.Now()
		task, cancel := context.WithTimeout(d.ctx, 10*time.Second)
		err := d.device.Step(task, 6*time.Second)
		cancel()
		if d.ctx.Err() != nil || !d.current() {
			return
		}
		if err != nil {
			// A verified early media receipt has not advanced the device
			// cursor. Let the exact call attach until the previous witness
			// expires, but never create or extend a witness from this error.
			if errors.Is(err, prepared.ErrMediaRoutePending) {
				if !waitDeviceInbox(d.ctx, 150*time.Millisecond) {
					return
				}
				continue
			}
			d.window.Store(nil)
			d.wake()
			delay = max(150*time.Millisecond, min(2*delay, 2*time.Second))
			if !waitDeviceInbox(d.ctx, delay) {
				return
			}
			continue
		}
		now := time.Now()
		old := d.window.Load()
		if old == nil || !now.Before(old.expires) {
			if generation == math.MaxUint64 {
				return
			}
			generation++
		}
		d.window.Store(&inboxWindow{generation, now.Add(16 * time.Second)})
		d.wake()
		delay = 0
		if until := 100*time.Millisecond - time.Since(started); until > 0 && !waitDeviceInbox(d.ctx, until) {
			return
		}
	}
}

func waitDeviceInbox(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// CurrentWitness captures one fresh device sync generation without I/O.
// It says that the authenticated reader is current and events have been
// applied or durably retained as ciphertext. It is not proof of any event
// or recipient authorization, media-key installation or room roster.
func (d *GoDeviceInboxOwner) CurrentWitness() (func() bool, bool) {
	if d == nil || d.closed.Load() || d.ctx.Err() != nil || !d.current() {
		return nil, false
	}
	begin := d.window.Load()
	if begin == nil || !time.Now().Before(begin.expires) {
		return nil, false
	}
	return func() bool {
		now := d.window.Load()
		return now != nil && now.number == begin.number && time.Now().Before(now.expires) &&
			!d.closed.Load() && d.ctx.Err() == nil && d.current()
	}, true
}

func (d *GoDeviceInboxOwner) AwaitWitness(ctx context.Context) (func() bool, error) {
	if d == nil || ctx == nil {
		return nil, ErrDeviceInboxOwner
	}
	// The periodic check permits multiple waiters without sharing a nonce.
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for ctx.Err() == nil && d.ctx.Err() == nil {
		if f, ok := d.CurrentWitness(); ok {
			return f, nil
		}
		select {
		case <-ctx.Done():
		case <-d.stopped:
			return nil, ErrDeviceInboxOwner
		case <-d.changed:
		case <-t.C:
		}
	}
	return nil, errors.Join(ErrDeviceInboxOwner, ctx.Err(), d.ctx.Err())
}

func (d *GoDeviceInboxOwner) Close() error {
	if d == nil {
		return nil
	}
	d.closeOnce.Do(func() {
		d.closed.Store(true)
		d.stop()
		<-d.stopped
		d.closeErr = d.device.Close()
	})
	return d.closeErr
}
