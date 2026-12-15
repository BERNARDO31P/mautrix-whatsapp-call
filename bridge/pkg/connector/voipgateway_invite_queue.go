package connector

import (
	"context"
	"errors"
	"slices"
	"time"
)

const rtcProviderInviteQueueDepth = 8
const rtcProviderInviteBudget = 10 * time.Second

var errRTCProviderInviteQueueFull = errors.New("group invitation queue full")

type rtcProviderInvite struct {
	targets  []string
	deadline time.Time
}

func enqueueRTCProviderInvite(ctx context.Context, queue chan<- rtcProviderInvite, targets []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	invite := rtcProviderInvite{targets: slices.Clone(targets), deadline: time.Now().Add(rtcProviderInviteBudget)}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case queue <- invite:
		return nil
	default:
		return errRTCProviderInviteQueueFull
	}
}

// Authorized group follow-ups run in order, never on the sole media reader.
// Queue time and provider I/O share one deadline; no retry after an ambiguous
// provider send. The gateway owns cancellation, and must never reuse this
// worker or its queue for a replacement call.
func runRTCProviderInvites(ctx context.Context, queue <-chan rtcProviderInvite, submit func(context.Context, []string) error, report func(error)) {
	for {
		select {
		case <-ctx.Done():
			return
		case invite, ok := <-queue:
			if !ok || ctx.Err() != nil {
				return
			}
			attempt, cancel := context.WithDeadline(ctx, invite.deadline)
			err := attempt.Err()
			if err == nil {
				err = submit(attempt, invite.targets)
			}
			cancel()
			if err != nil && ctx.Err() == nil {
				report(err)
			}
		}
	}
}
