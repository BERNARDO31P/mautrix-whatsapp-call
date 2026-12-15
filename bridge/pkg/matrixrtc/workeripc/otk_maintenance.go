//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"time"
)

// Profiles stagger by device identity and cap concurrent maintenance.
// The normal call inbox continues independently from a remote key query.
var keyMaintenanceLimit = make(chan struct{}, 4)

func keyMaintenanceDelay(user, device string) time.Duration {
	h := sha256.Sum256([]byte(user + "\x00" + device))
	return time.Duration(binary.BigEndian.Uint16(h[:2])%30000) * time.Millisecond
}

func newKeyMaintenanceSchedule(delay time.Duration) keyMaintenanceSchedule {
	return keyMaintenanceSchedule{initial: delay, interval: 45 * time.Second, max: 5 * time.Minute}
}

type keyMaintenanceSchedule struct{ initial, interval, max time.Duration }

func maintainDeviceKeys(ctx context.Context, plan keyMaintenanceSchedule, run func(context.Context) error) {
	if ctx == nil || ctx.Err() != nil || run == nil || plan.initial < 0 || plan.interval <= 0 || plan.max < plan.interval {
		return
	}
	timer := time.NewTimer(plan.initial)
	defer timer.Stop()
	delay := plan.interval
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		select {
		case <-ctx.Done():
			return
		case keyMaintenanceLimit <- struct{}{}:
		}
		if ctx.Err() != nil {
			<-keyMaintenanceLimit
			return
		}
		e := run(ctx)
		<-keyMaintenanceLimit
		if ctx.Err() != nil {
			return
		}
		if e == nil {
			delay = plan.interval
		} else if delay >= plan.max/2 {
			delay = plan.max
		} else {
			delay *= 2
		}
		timer.Reset(delay)
	}
}
