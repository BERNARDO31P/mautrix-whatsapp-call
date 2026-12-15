//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"sync/atomic"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

// Do not turn a shared SFU/network outage into a token-request burst. Each
// ghost gets its original target and an independent epoch; only three child
// reconnects may be making requests concurrently in one admitted group.
const groupRecoveryConcurrency = 3

func runGroupChild(ctx context.Context, child *JoinedGoRoom, physical *sfuroom.Room, publisher *ghostPublisher,
	slot *groupTransportPublisher, authority *groupChildAuthority, repairSlots chan struct{}, build func(*sfuroom.Room, AdmittedGoMedia) (*ghostPublisher, error)) error {
	var repairing atomic.Pointer[groupChildAuthority] // exclusive to this ghost
	for ctx.Err() == nil {
		// Each physical generation has exactly one rotation loop. Join it
		// before taking a new key index or touching its encoder state.
		if err := watchGroupChildTransport(ctx, physical.TransportDone(), func(ctx context.Context) error {
			return child.RunSenderRotation(ctx, publisher.rotateSenderOutput)
		}); ctx.Err() != nil || !physical.RecoveryEligible() || !authority.current() || !authority.ready() {
			return errors.Join(ErrGroupPublication, err, ctx.Err())
		}
		task, stop := context.WithTimeout(ctx, pairRecoveryBudget)
		release, err := acquireGroupRecovery(task, repairSlots)
		if err != nil {
			stop()
			return err
		}
		nextPhysical, next, err := replaceGroupChild(task, child, physical, publisher, slot, authority, &repairing, build)
		release()
		stop()
		if err != nil {
			return err
		}
		physical, publisher = nextPhysical, next
	}
	return ctx.Err()
}

// The same deadline covers waiting for a slot and all physical retries.
func acquireGroupRecovery(ctx context.Context, slots chan struct{}) (func(), error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	select {
	case slots <- struct{}{}:
		if ctx.Err() != nil {
			<-slots
			return nil, ctx.Err()
		}
		return func() { <-slots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// One transaction owns a specific child's physical slot. Independent children
// never share a slot, sender key, media queue, or committed control state.
func replaceGroupChild(ctx context.Context, child *JoinedGoRoom, physical *sfuroom.Room, publisher *ghostPublisher,
	slot *groupTransportPublisher, authority *groupChildAuthority, repairing *atomic.Pointer[groupChildAuthority],
	build func(*sfuroom.Room, AdmittedGoMedia) (*ghostPublisher, error)) (*sfuroom.Room, *ghostPublisher, error) {
	var nextPhysical *sfuroom.Room
	recover := func(job context.Context) (*ghostPublisher, func() bool, error) {
		media, err := child.recoverGroupChild(job, physical, authority)
		if err != nil {
			return nil, nil, err
		}
		nextPhysical = child.primarySFU()
		next, err := build(nextPhysical, media)
		if err != nil {
			return nil, nil, err
		}
		return next, func() bool { return nextPhysical.Usable() && media.Current() }, nil
	}
	next, err := replaceGroupPublication(ctx, publisher, slot, authority, repairing, recover)
	if err != nil {
		return nil, nil, err
	}
	return nextPhysical, next, nil
}

// replaceGroupPublication owns the routed slot transaction. The callback
// refreshes the approved SFU transport and keys; it doesn't own or publish the
// slot. Controls that can't be proven settled retire the transaction.
func replaceGroupPublication(ctx context.Context, publisher *ghostPublisher, slot *groupTransportPublisher,
	authority *groupChildAuthority, repairing *atomic.Pointer[groupChildAuthority],
	recover func(context.Context) (*ghostPublisher, func() bool, error)) (*ghostPublisher, error) {
	if ctx.Err() != nil || !authority.current() || !authority.ready() || !repairing.CompareAndSwap(nil, authority) {
		return nil, ErrGroupPublication
	}
	defer repairing.CompareAndSwap(authority, nil)
	prior := slot.current.Load()
	if prior == nil || prior.sink != publisher {
		return nil, ErrGroupPublication
	}
	gap, err := slot.suspend(prior)
	if err != nil {
		return nil, err
	}
	var state retiredGroupControls
	if slot.journal.Load() == nil {
		state, err = publisher.retiredControls()
		if err != nil {
			return nil, err
		}
	}
	job, stop := context.WithTimeout(ctx, pairRecoveryBudget)
	defer stop()
	next, usable, err := recover(job)
	if err != nil || job.Err() != nil || next == nil || usable == nil {
		if next != nil {
			err = errors.Join(err, next.Close())
		}
		return nil, errors.Join(ErrGroupPublication, err, job.Err())
	}
	if !authority.current() || !authority.ready() || !usable() {
		return nil, errors.Join(ErrGroupPublication, next.Close())
	}
	current := func() bool { return job.Err() == nil && authority.current() && authority.ready() }
	if slot.journal.Load() != nil {
		if err = slot.restoreJournal(gap, next, current, usable); err != nil {
			return nil, errors.Join(err, next.Close())
		}
	} else {
		if err = next.restoreControls(state); err != nil {
			return nil, errors.Join(err, next.Close())
		}
		if !slot.restoreGuarded(gap, next, current, usable) {
			return nil, errors.Join(ErrGroupPublication, next.Close())
		}
	}
	return next, nil
}

func watchGroupChildTransport(ctx context.Context, retired <-chan struct{}, rotate func(context.Context) error) error {
	rotation, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() { result <- rotate(rotation) }()
	select {
	case err := <-result:
		return err
	case <-retired:
	case <-ctx.Done():
	}
	stop()
	return <-result
}
