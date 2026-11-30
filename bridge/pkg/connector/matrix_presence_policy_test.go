package connector

import (
	"testing"
	"time"
)

func TestMatrixPresencePolicy(t *testing.T) {
	for _, tc := range []struct {
		state            string
		available, known bool
	}{
		{"online", true, true}, {"offline", false, true},
		{"unavailable", false, true}, {"", false, false}, {"unknown", false, false},
	} {
		a, k := matrixPresenceAvailable(tc.state)
		if a != tc.available || k != tc.known {
			t.Fatalf("state %q: available=%v known=%v", tc.state, a, k)
		}
	}
}

func TestMatrixNativePresenceFreshness(t *testing.T) {
	now := time.Unix(1000, 0)
	maxAge := 90 * time.Second
	if !nativePresenceFresh(now.Add(-89*time.Second), now, maxAge) ||
		nativePresenceFresh(now.Add(-90*time.Second), now, maxAge) ||
		nativePresenceFresh(time.Time{}, now, maxAge) ||
		nativePresenceFresh(now.Add(time.Second), now, maxAge) {
		t.Fatal("native online status must expire without a fresh Matrix observation")
	}
}

func TestMatrixPresenceOwner(t *testing.T) {
	const owner = "@owner:example.org"
	if !matrixPresenceOwner(owner, owner, false) ||
		matrixPresenceOwner("", owner, false) ||
		matrixPresenceOwner(owner, "@other:example.org", false) ||
		matrixPresenceOwner(owner, owner, true) {
		t.Fatal("presence must be restricted to the opted-in foreground owner")
	}
}

func TestMatrixPresencePrivacyPolicy(t *testing.T) {
	for _, tc := range []struct {
		online, lastSeen string
		allowed          bool
	}{
		{"all", "none", true}, {"all", "contacts", true},
		{"match_last_seen", "all", true}, {"match_last_seen", "contacts", true},
		{"match_last_seen", "contact_blacklist", true},
		{"match_last_seen", "none", false}, {"match_last_seen", "", false},
		{"match_last_seen", "unknown", false}, {"", "all", false},
		{"unknown", "all", false}, {"none", "all", false},
	} {
		if got := matrixPresencePrivacyAllows(tc.online, tc.lastSeen); got != tc.allowed {
			t.Fatalf("online=%q lastSeen=%q: got %v want %v", tc.online, tc.lastSeen, got, tc.allowed)
		}
	}
}

func TestMatrixPresenceMultipleOwners(t *testing.T) {
	owners := []string{"@alice:example.org", "@bob:example.org", "*"}
	for _, tc := range []struct {
		owner               string
		background, allowed bool
	}{
		{"@legacy:example.org", false, true}, {"@alice:example.org", false, true},
		{"@bob:example.org", false, true}, {"@other:example.org", false, false},
		{"@alice:example.org", true, false}, {"*", false, false}, {"", false, false},
	} {
		if got := matrixPresenceOwnerAllowed("@legacy:example.org", owners, tc.owner, tc.background); got != tc.allowed {
			t.Fatalf("owner=%q background=%v: got %v want %v", tc.owner, tc.background, got, tc.allowed)
		}
	}
}

func TestLegacyPresenceRequestLifetime(t *testing.T) {
	now := time.Unix(100, 0)
	request := legacyPresenceRequest{available: true, epoch: 4, created: now}
	if !request.current(4, now) || !request.current(4, now.Add(29*time.Second)) || request.current(4, now.Add(30*time.Second)) || request.current(5, now) || request.current(4, now.Add(-time.Second)) {
		t.Fatal("only recent online requests from the current connection may be sent")
	}
	request.available = false
	if !request.current(4, now.Add(time.Hour)) || request.current(5, now) {
		t.Fatal("withdrawals must remain valid only for the current connection")
	}
}
