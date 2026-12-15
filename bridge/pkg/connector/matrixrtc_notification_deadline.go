package connector

import "time"

const (
	rtcMaxLifetimeMS = int64(120_000)
	rtcClockSkew     = 30 * time.Second
	// MSC4075 receiver clock rule, as implemented by Matrix JS SDK 45.2.0.
	rtcSenderAheadOfOrigin = 20 * time.Second
)

// rtcNotificationDeadline is called after resolving legacy timestamp and
// lifetime defaults. Retain the bridge's existing absolute future-skew
// rejection; the MSC4075 rules may shorten, but never extend, that budget.
func rtcNotificationDeadline(senderTS, originTS, lifetimeMS int64, now time.Time) (time.Time, bool) {
	if senderTS <= 0 || lifetimeMS <= 0 {
		return time.Time{}, false
	}
	if lifetimeMS > rtcMaxLifetimeMS {
		lifetimeMS = rtcMaxLifetimeMS
	}
	sent := time.UnixMilli(senderTS)
	if sent.After(now.Add(rtcClockSkew)) {
		return time.Time{}, false
	}
	if originTS > 0 {
		origin := time.UnixMilli(originTS)
		if sent.After(origin.Add(rtcSenderAheadOfOrigin)) {
			sent = origin
		}
	}
	deadline := sent.Add(time.Duration(lifetimeMS) * time.Millisecond)
	if cap := now.Add(time.Duration(rtcMaxLifetimeMS) * time.Millisecond); deadline.After(cap) {
		deadline = cap
	}
	if !now.Before(deadline) {
		return time.Time{}, false
	}
	return deadline, true
}
