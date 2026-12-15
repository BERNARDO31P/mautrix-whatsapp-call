package connector

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRTCRingDeadlineWinsEvenWhenTimerCallbackHasNotRun(t *testing.T) {
	at := time.Now()
	deadline := at.Add(time.Hour)
	ctx, stop, accept := newRTCRingLifetimeAt(context.Background(), deadline, func() time.Time { return at })
	defer stop()
	at = deadline
	accept()
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal("late acceptance renewed the expired ring")
	}
}

func TestRTCRingLaterAcceptanceDoesNotCancelEarlierAdmission(t *testing.T) {
	at := time.Now()
	deadline := at.Add(time.Hour)
	ctx, stop, accept := newRTCRingLifetimeAt(context.Background(), deadline, func() time.Time { return at })
	defer stop()
	accept()
	at = deadline
	accept()
	if ctx.Err() != nil {
		t.Fatal("a repeat callback canceled an admitted call")
	}
}

func TestRTCRingAlreadyExpiredAtStartup(t *testing.T) {
	at := time.Now()
	ctx, stop, _ := newRTCRingLifetimeAt(context.Background(), at, func() time.Time { return at })
	defer stop()
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal("an expired ring was admitted before its timer could run")
	}
}
