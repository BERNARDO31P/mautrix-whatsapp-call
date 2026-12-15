//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"errors"
	"slices"
	"testing"
)

type fixtureCutoverDriver struct {
	seen                []string
	fail, rollbackFails string
	cancel              context.CancelFunc
}

func (d *fixtureCutoverDriver) step(ctx context.Context, name string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	d.seen = append(d.seen, name)
	if name == d.fail || name == d.rollbackFails {
		if d.cancel != nil && name == d.fail {
			d.cancel()
		}
		return errors.New("synthetic failure")
	}
	return nil
}
func (d *fixtureCutoverDriver) check(c context.Context) error   { return d.step(c, "preflight") }
func (d *fixtureCutoverDriver) reserve(c context.Context) error { return d.step(c, "journal") }
func (d *fixtureCutoverDriver) stopNativeConnector(c context.Context) error {
	return d.step(c, "stop old connector")
}
func (d *fixtureCutoverDriver) stopNativeProvisioner(c context.Context) error {
	return d.step(c, "stop native provisioner")
}
func (d *fixtureCutoverDriver) stopNativeWorker(c context.Context) error {
	return d.step(c, "stop native worker")
}
func (d *fixtureCutoverDriver) startGoWorker(c context.Context) error {
	return d.step(c, "start Go worker")
}
func (d *fixtureCutoverDriver) verifyGoWorker(c context.Context) error {
	return d.step(c, "verify Go worker")
}
func (d *fixtureCutoverDriver) startGoConnector(c context.Context) error {
	return d.step(c, "start connector on Go")
}
func (d *fixtureCutoverDriver) verifyGoConnector(c context.Context) error {
	return d.step(c, "verify connector socket")
}
func (d *fixtureCutoverDriver) activated(c context.Context) error { return d.step(c, "commit receipt") }
func (d *fixtureCutoverDriver) restoreNative(c context.Context) error {
	return d.step(c, "restore native")
}
func (d *fixtureCutoverDriver) restored(c context.Context) error {
	return d.step(c, "confirm restored")
}

func TestGoCutoverWaitsForWorkerAndRestoresNativeOnAnyMutationFailure(t *testing.T) {
	order := []string{"preflight", "journal", "stop old connector", "stop native provisioner", "stop native worker", "start Go worker", "verify Go worker", "start connector on Go", "verify connector socket", "commit receipt"}
	d := &fixtureCutoverDriver{}
	if e := performGoCutover(context.Background(), d); e != nil || !slices.Equal(order, d.seen) {
		t.Fatalf("cutover out of order: %v, %v", e, d.seen)
	}
	for index, step := range order {
		t.Run(step, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			d := &fixtureCutoverDriver{fail: step, cancel: cancel}
			e := performGoCutover(ctx, d)
			var expected []string
			if index < 2 {
				expected = order[:index+1]
				if !errors.Is(e, errCutoverPreflight) {
					t.Fatal("failed preflight was not distinguished")
				}
			} else {
				expected = append(append([]string{}, order[:index+1]...), "restore native", "confirm restored")
				if !errors.Is(e, errCutoverRecovered) {
					t.Fatal("verified rollback was not reported")
				}
			}
			if !slices.Equal(expected, d.seen) {
				t.Fatalf("failed %s execution order: %v", step, d.seen)
			}
		})
	}
	d = &fixtureCutoverDriver{fail: "verify Go worker", rollbackFails: "restore native"}
	if e := performGoCutover(context.Background(), d); !errors.Is(e, errCutoverRollback) || slices.Contains(d.seen, "confirm restored") {
		t.Fatalf("failed rollback reported as healthy: %v", e)
	}
}
