package connector

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDMProfileDue(t *testing.T) {
	now := time.Unix(1000000, 0)
	for _, tc := range []struct {
		name        string
		last        time.Time
		force, want bool
	}{
		{"new", time.Time{}, false, true},
		{"recent", now.Add(-23 * time.Hour), false, false},
		{"exactly_daily", now.Add(-24 * time.Hour), false, true},
		{"overdue", now.Add(-25 * time.Hour), false, true},
		{"clock_reset", now.Add(time.Hour), false, true},
		{"manual", now, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := dmProfileDue(tc.last, now, tc.force); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestWaitMetadataCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if waitMetadata(ctx, time.Hour) {
		t.Fatal("cancelled wait succeeded")
	}
	if !waitMetadata(context.Background(), 0) {
		t.Fatal("ready wait failed")
	}
}

func TestMetadataRateLimit(t *testing.T) {
	for _, message := range []string{"info query returned status 429: rate-overlimit", "Too Many Requests", "rate-overlimit"} {
		if !isMetadataRateLimited(errors.New(message)) {
			t.Fatalf("missed %s", message)
		}
	}
	if isMetadataRateLimited(nil) || isMetadataRateLimited(errors.New("context deadline exceeded")) {
		t.Fatal("false rate limit")
	}
	if dmProfileRateLimitCooldown < 15*time.Minute {
		t.Fatal("cooldown too short")
	}
}
