//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"errors"
	"time"
)

var (
	errCutoverPreflight = errors.New("no cutover was attempted: candidate or current installation failed preflight")
	errCutoverRecovered = errors.New("Go cutover stopped; the native services were restored and verified")
	errCutoverRollback  = errors.New("Go cutover stopped and native rollback could not be verified; inspect the retained cutover journal")
)

// cutoverDriver is private to the maintenance command. Preflight and
// reserve must themselves be non-destructive. An already-open stage record
// blocks any second apply, even after process termination.
type cutoverDriver interface {
	check(context.Context) error
	reserve(context.Context) error
	stopNativeConnector(context.Context) error
	stopNativeProvisioner(context.Context) error
	stopNativeWorker(context.Context) error
	startGoWorker(context.Context) error
	verifyGoWorker(context.Context) error
	startGoConnector(context.Context) error
	verifyGoConnector(context.Context) error
	activated(context.Context) error
	restoreNative(context.Context) error
	restored(context.Context) error
}

// performGoCutover is entered only from an explicit maintenance command.
// Keeping the old connector stopped during the socket handoff avoids
// accepting new calls into both worker variants. The durable record is not
// cleared on failure, even when rollback can be confirmed.
func performGoCutover(ctx context.Context, d cutoverDriver) error {
	if ctx == nil || ctx.Err() != nil || d == nil {
		return errCutoverPreflight
	}
	if d.check(ctx) != nil || ctx.Err() != nil || d.reserve(ctx) != nil {
		return errCutoverPreflight
	}
	for _, step := range []func(context.Context) error{
		d.stopNativeConnector, d.stopNativeProvisioner, d.stopNativeWorker, d.startGoWorker,
		d.verifyGoWorker, d.startGoConnector, d.verifyGoConnector, d.activated,
	} {
		if ctx.Err() != nil || step(ctx) != nil {
			// Rollback does not inherit a canceled caller context.
			task, stop := context.WithTimeout(context.Background(), 3*time.Minute)
			defer stop()
			if d.restoreNative(task) != nil || d.restored(task) != nil {
				return errCutoverRollback
			}
			return errCutoverRecovered
		}
	}
	return nil
}
