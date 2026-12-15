//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import "testing"

func TestLegacyRouteReviewLabelsOnlyUnmatchedIdentitiesByBestEvidence(t *testing.T) {
	ready := []legacyReadyPair{{User: "none"}, {User: "room"}, {User: "owner"}, {User: "login"}, {User: "direction"}, {User: "bound"}}
	progress := map[string]legacyReviewProgress{"room": reviewPortalSeen, "owner": reviewOwnerSeen, "login": reviewLoginSeen,
		"direction": reviewDirectionAllowed, "bound": reviewBindingProved}
	advanceLegacyReview(progress, "login", reviewPortalSeen)
	covered := map[string]bool{"bound": true}
	n, out := summarizeLegacyReviewGaps(ready, progress, covered)
	if n != 5 || out != (legacyReviewGapCounts{NoPortal: 1, NoOwner: 1, NoLogin: 1, NoRights: 1, NoBinding: 1}) {
		t.Fatalf("unexpected reason counts: %d %#v", n, out)
	}
}
