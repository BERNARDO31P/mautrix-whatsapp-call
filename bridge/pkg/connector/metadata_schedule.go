package connector

import (
	"context"
	"errors"
	"strings"
	"time"
)

func waitMetadata(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

func dmProfileDue(last, now time.Time, force bool) bool {
	return force || last.IsZero() || last.After(now) || !last.Add(24*time.Hour).After(now)
}

// The observed WA backoff values reach 862 seconds. Use a conservative
// cooldown when the dependency does not expose structured retry metadata.
const dmProfileRateLimitCooldown = 30 * time.Minute

var errDMProfileBackoff = errors.New("WhatsApp profile rate-limit cooldown active")

func isMetadataRateLimited(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "rate-overlimit") || strings.Contains(message, "status 429") || strings.Contains(message, "too many requests")
}
