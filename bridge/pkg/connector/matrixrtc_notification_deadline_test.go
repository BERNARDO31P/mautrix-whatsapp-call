package connector

import (
	"testing"
	"time"
)

func TestRTCNotificationDeadline(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	for _, tc := range []struct {
		name           string
		sender, origin time.Duration
		lifetime       int64
		remaining      time.Duration
		valid          bool
	}{
		{"normal", -5 * time.Second, -4 * time.Second, 90_000, 85 * time.Second, true},
		{"exact sender skew boundary", 20 * time.Second, 0, 90_000, 110 * time.Second, true},
		{"sender ahead of origin", 25 * time.Second, 0, 90_000, 90 * time.Second, true},
		{"origin fallback already expired", 0, -100 * time.Second, 90_000, 0, false},
		{"remaining lifetime capped", 10 * time.Second, 0, 120_000, 120 * time.Second, true},
		{"advertised lifetime capped", -5 * time.Second, 0, 600_000, 115 * time.Second, true},
		{"absolute future skew rejected", 31 * time.Second, 0, 90_000, 0, false},
		{"exact expiry rejected", -90 * time.Second, -90 * time.Second, 90_000, 0, false},
		{"past expiry rejected", -91 * time.Second, -91 * time.Second, 90_000, 0, false},
		{"invalid lifetime rejected", 0, 0, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deadline, valid := rtcNotificationDeadline(now.Add(tc.sender).UnixMilli(), now.Add(tc.origin).UnixMilli(), tc.lifetime, now)
			if valid != tc.valid {
				t.Fatalf("valid = %v, want %v (deadline %v)", valid, tc.valid, deadline)
			}
			if valid && !deadline.Equal(now.Add(tc.remaining)) {
				t.Fatalf("deadline = %v, want %v", deadline, now.Add(tc.remaining))
			}
		})
	}
	if _, valid := rtcNotificationDeadline(0, now.UnixMilli(), 90_000, now); valid {
		t.Fatal("accepted an unresolved sender timestamp")
	}
	deadline, valid := rtcNotificationDeadline(now.UnixMilli(), 0, 90_000, now)
	if !valid || !deadline.Equal(now.Add(90*time.Second)) {
		t.Fatal("missing legacy origin timestamp changed a valid sender deadline")
	}
}
