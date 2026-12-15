package connector

import (
	"context"
	"sync/atomic"
	"time"
)

func newRTCRingLifetime(parent context.Context, deadline time.Time) (context.Context, context.CancelFunc, func()) {
	return newRTCRingLifetimeAt(parent, deadline, time.Now)
}

func newRTCRingLifetimeAt(parent context.Context, deadline time.Time, now func() time.Time) (context.Context, context.CancelFunc, func()) {
	ctx, cancel := context.WithCancel(parent)
	// Timer.Stop alone cannot prevent a callback that has already been
	// scheduled. Acceptance and expiry must claim the same one-shot fence.
	var ringSettled atomic.Bool
	expire := func() {
		if ringSettled.CompareAndSwap(false, true) {
			cancel()
		}
	}
	wait := deadline.Sub(now())
	var timer *time.Timer
	if wait <= 0 {
		expire()
	} else {
		timer = time.AfterFunc(wait, expire)
	}
	stop := func() {
		ringSettled.Store(true)
		if timer != nil {
			timer.Stop()
		}
		cancel()
	}
	accept := func() {
		// The timer callback may be delayed. Its scheduling is not proof
		// that the absolute ring deadline is still open.
		if now().Before(deadline) {
			ringSettled.CompareAndSwap(false, true)
		} else {
			expire()
		}
		if timer != nil {
			timer.Stop()
		}
	}
	return ctx, stop, accept
}
