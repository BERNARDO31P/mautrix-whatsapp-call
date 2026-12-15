//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestProfiledGroupKeyBarrierRequiresEveryDeviceIncludingController(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	b := groupKeyBarrier{needed: 3, release: make(chan struct{})}
	registered := make(chan struct{}, 3)
	finished := make(chan error, 3)
	wrap := b.bind(ctx, func(AdmittedGoMedia) (func(), error) {
		registered <- struct{}{}
		return func() {}, nil
	})
	run := func() {
		go func() {
			release, e := wrap(AdmittedGoMedia{})
			if release == nil {
				e = errors.Join(e, ErrGroupPublication)
			}
			finished <- e
		}()
	}
	run()
	run()
	<-registered
	<-registered
	select {
	case <-finished:
		t.Fatal("child registrations alone distributed replacement keys")
	default:
	}
	run()
	<-registered
	for range 3 {
		select {
		case e := <-finished:
			if e != nil {
				t.Fatal(e)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestProfiledGroupKeyBarrierRetainsCleanupWhenAnotherDeviceFails(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	b := groupKeyBarrier{needed: 2, release: make(chan struct{})}
	reg := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		release, e := b.bind(ctx, func(AdmittedGoMedia) (func(), error) {
			close(reg)
			return func() {}, nil
		})(AdmittedGoMedia{})
		if release == nil {
			e = ErrGroupPublication
		}
		done <- e
	}()
	<-reg
	expected := errors.New("profile has no exact route")
	_, e := b.bind(ctx, func(AdmittedGoMedia) (func(), error) { return nil, expected })(AdmittedGoMedia{})
	if !errors.Is(e, expected) {
		t.Fatal(e)
	}
	stop()
	select {
	case e := <-done:
		if !errors.Is(e, context.Canceled) {
			t.Fatal("a partial registration was activated or could not be cleaned up:", e)
		}
	case <-time.After(time.Second):
		t.Fatal("partial activation did not settle")
	}
}
