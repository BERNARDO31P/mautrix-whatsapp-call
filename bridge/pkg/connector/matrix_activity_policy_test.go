package connector

import (
	"testing"
	"time"
)

func TestMatrixActivityExpiryAndGeneration(t *testing.T) {
	now := time.Unix(1000, 0)
	ttl := matrixActivityDuration(60)
	a := &matrixActivityObservation{epoch: 7, at: now}
	if got := a.until(7, now, ttl); !got.Equal(now.Add(ttl)) {
		t.Fatal(got)
	}
	if !a.until(7, now.Add(ttl), ttl).IsZero() || !a.until(8, now, ttl).IsZero() || !a.until(7, now.Add(-time.Second), ttl).IsZero() || !a.until(7, now, 0).IsZero() {
		t.Fatal("stale, future, disabled or foreign activity")
	}
	b := &matrixActivityObservation{epoch: 7, at: now.Add(20 * time.Second)}
	if !b.supersedes(a) || a.supersedes(b) || b.supersedes(b) || !b.until(7, now.Add(ttl), ttl).Equal(now.Add(80*time.Second)) {
		t.Fatal("expiry extension or replay ordering")
	}
	c := &matrixActivityObservation{epoch: 8, at: now}
	if !c.supersedes(b) || b.supersedes(c) {
		t.Fatal("connection fence")
	}
	if matrixActivityDuration(0) != 0 || matrixActivityDuration(-1) != 0 || matrixActivityDuration(301) != 300*time.Second {
		t.Fatal("duration bounds")
	}
	if !(*matrixActivityObservation)(nil).until(7, now, ttl).IsZero() {
		t.Fatal("missing activity")
	}
}
