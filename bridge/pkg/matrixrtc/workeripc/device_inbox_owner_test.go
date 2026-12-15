//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"errors"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"sync/atomic"
	"testing"
	"time"
)

type deviceStepperFixture struct {
	results chan error
	closed  atomic.Int32
}

func (f *deviceStepperFixture) Step(ctx context.Context, _ time.Duration) error {
	select {
	case e := <-f.results:
		return e
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (f *deviceStepperFixture) Close() error { f.closed.Add(1); return nil }

func TestDeviceInboxFailurePermanentlyRevokesWitnessButRecoveryUsesSameOwner(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	f := &deviceStepperFixture{results: make(chan error, 4)}
	d, e := openDeviceInboxOwner(ctx, func() bool { return true }, f)
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	if _, ok := d.CurrentWitness(); ok {
		t.Fatal("initial device readiness was assumed")
	}
	f.results <- nil
	first, e := d.AwaitWitness(ctx)
	if e != nil || !first() {
		t.Fatal(e)
	}
	f.results <- errors.New("durable index not committed")
	deadline := time.After(time.Second)
	for first() {
		select {
		case <-deadline:
			t.Fatal("failed request retained current witness")
		case <-time.After(time.Millisecond):
		}
	}
	if _, ok := d.CurrentWitness(); ok {
		t.Fatal("failure was treated as successful sync")
	}
	f.results <- nil
	second, e := d.AwaitWitness(ctx)
	if e != nil || !second() || first() {
		t.Fatal("recovery reused revoked witness", e)
	}
	if e = d.Close(); e != nil || second() || f.closed.Load() != 1 {
		t.Fatal("profile close did not stop exactly one device inbox", e)
	}
}

func TestEarlyKeyDoesNotUndoOrRenewThePreviousDurableWitness(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	f := &deviceStepperFixture{results: make(chan error, 4)}
	d, e := openDeviceInboxOwner(ctx, func() bool { return true }, f)
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	f.results <- nil
	witness, e := d.AwaitWitness(ctx)
	if e != nil {
		t.Fatal(e)
	}
	original := d.window.Load()
	f.results <- prepared.ErrMediaRoutePending
	time.Sleep(275 * time.Millisecond)
	if !witness() || d.window.Load() != original {
		t.Fatal("early media key revived, renewed or retired the previous durable observation")
	}
	f.results <- nil
	for witness() && d.window.Load() == original && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if !witness() || d.window.Load() == original {
		t.Fatal("settled pending key did not retain fresh continuity")
	}
}
