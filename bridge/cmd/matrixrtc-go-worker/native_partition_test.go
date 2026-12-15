//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"testing"
)

func TestNativeUpgradePartitionPreservesBlockedIdentitiesAndRefusesCoverageLoss(t *testing.T) {
	ctx := context.Background()
	ready := []legacyReadyPair{{User: "@active:test.invalid", Device: "ACTIVE"},
		{User: "@no-login:test.invalid", Device: "UNBOUND"}, {User: "@restricted:test.invalid", Device: "RESTRICTED"}}
	selected := []issueTarget{{User: ready[0].User, FallbackDevice: ready[0].Device}}
	progress := map[string]legacyReviewProgress{ready[0].User: reviewBindingProved,
		ready[1].User: reviewOwnerSeen, ready[2].User: reviewLoginSeen}
	preserved, err := stageNativePartition(ctx, ready, selected, progress)
	if err != nil || len(preserved) != 2 || preserved[0].Reason != "no_matching_login" ||
		preserved[1].Reason != "room_call_permissions" || !validateNativePartition(ready, selected, preserved) {
		t.Fatal("verified restrictions did not preserve both native identities", err)
	}
	if validateNativePartition(ready, selected, preserved[:1]) {
		t.Fatal("a missing original identity was accepted")
	}
	preserved[0].Device = "REPLACED"
	if validateNativePartition(ready, selected, preserved) {
		t.Fatal("a device replaced since inventory was accepted")
	}
	for _, state := range []legacyReviewProgress{reviewNoPortal, reviewPortalSeen, reviewDirectionAllowed, reviewBindingProved} {
		progress[ready[1].User] = state
		if rows, err := stageNativePartition(ctx, ready, selected, progress); err == nil || rows != nil {
			t.Fatal("an unknown or potentially callable identity was treated as preserved-inactive", state)
		}
	}
}
