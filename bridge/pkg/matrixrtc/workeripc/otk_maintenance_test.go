//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestGoDeviceKeyMaintenanceStaggersAndStopsWithRetiredProfile(t *testing.T) {
	a := keyMaintenanceDelay("@peer:example.org", "A")
	b := keyMaintenanceDelay("@peer:example.org", "B")
	if a == b || a >= 30*time.Second || b >= 30*time.Second {
		t.Fatal("device maintenance did not stagger bounded startup")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	seen := make(chan struct{}, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		maintainDeviceKeys(ctx, keyMaintenanceSchedule{interval: time.Millisecond, max: 4 * time.Millisecond}, func(task context.Context) error {
			if task.Err() != nil {
				return task.Err()
			}
			seen <- struct{}{}
			return errors.New("synthetic rate limit")
		})
	}()
	for i := 0; i < 2; i++ {
		select {
		case <-seen:
		case <-time.After(time.Second):
			t.Fatal("maintenance did not retry with backoff")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("maintenance leaked beyond retired device")
	}
}
