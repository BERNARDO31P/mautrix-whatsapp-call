//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// A review candidate is not an approval or a runtime input. It names
// only a route independently found in the portal state and connector DB.
type legacyReviewRoute struct {
	Login      string `json:"whatsapp_login_id"`
	Ghost      string `json:"ghost_mxid"`
	Room       string `json:"room_id"`
	Caller     string `json:"matrix_caller"`
	Peer       string `json:"whatsapp_peer"`
	Group      bool   `json:"group"`
	Direction  string `json:"direction"`
	SavedTrust bool   `json:"has_cached_verified_caller_device"`
}

type legacyReviewProgress uint8

const (
	reviewNoPortal legacyReviewProgress = iota
	reviewPortalSeen
	reviewOwnerSeen
	reviewLoginSeen
	reviewDirectionAllowed
	reviewBindingProved
)

func advanceLegacyReview(progress map[string]legacyReviewProgress, ghost string, reached legacyReviewProgress) {
	if progress != nil && progress[ghost] < reached {
		progress[ghost] = reached
	}
}

type legacyReviewGapCounts struct {
	NoPortal  int `json:"no_current_eligible_portal"`
	NoOwner   int `json:"no_eligible_joined_owner"`
	NoLogin   int `json:"no_matched_bridge_login"`
	NoRights  int `json:"no_permitted_call_direction"`
	NoBinding int `json:"no_exact_portal_binding"`
}

func summarizeLegacyReviewGaps(ready []legacyReadyPair, progress map[string]legacyReviewProgress, covered map[string]bool) (int, legacyReviewGapCounts) {
	var out legacyReviewGapCounts
	missing := 0
	for _, id := range ready {
		if covered[id.User] {
			continue
		}
		missing++
		switch progress[id.User] {
		case reviewNoPortal:
			out.NoPortal++
		case reviewPortalSeen:
			out.NoOwner++
		case reviewOwnerSeen:
			out.NoLogin++
		case reviewLoginSeen:
			out.NoRights++
		default:
			out.NoBinding++
		}
	}
	return missing, out
}

type legacyRouteReview struct {
	Schema         int                   `json:"schema"`
	NonAuthorizing bool                  `json:"non_authorizing"`
	Routes         []legacyReviewRoute   `json:"candidates"`
	Unmatched      int                   `json:"native_identities_without_candidate"`
	Gaps           legacyReviewGapCounts `json:"unmatched_reasons"`
}

func writeLegacyRouteReview(directory string, ready []legacyReadyPair, routes []legacyReviewRoute, progress map[string]legacyReviewProgress) error {
	if len(routes) > 2048 {
		return legacyPreparationStopped("the review exceeds the supported route inventory")
	}
	covered := map[string]bool{}
	owners := map[string]bool{}
	needsReview := map[string]bool{}
	for _, v := range routes {
		covered[v.Ghost] = true
		owners[v.Caller] = true
		if !v.SavedTrust {
			needsReview[v.Caller] = true
		}
	}
	missing, gaps := summarizeLegacyReviewGaps(ready, progress, covered)
	report := legacyRouteReview{Schema: 2, NonAuthorizing: true, Routes: routes, Unmatched: missing, Gaps: gaps}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil || len(raw) > 2<<20 {
		return legacyPreparationStopped("the candidate review could not be created")
	}
	if err = durablePrivateCreate(filepath.Join(directory, "legacy-route-review.details.json"), append(raw, '\n')); err != nil {
		return legacyPreparationStopped("the private candidate review could not be saved")
	}
	_, err = fmt.Fprintf(os.Stdout, "Private route review: %d candidate routes for %d Matrix callers; %d callers lack cached device trust on one or more routes; %d native identities have no route candidate. No approval was created.\n",
		len(routes), len(owners), len(needsReview), missing)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(os.Stdout, "Unmatched identities: no eligible current portal=%d; no joined owner=%d; no matching login=%d; no permitted call direction=%d; exact portal binding not proved=%d.\n",
		gaps.NoPortal, gaps.NoOwner, gaps.NoLogin, gaps.NoRights, gaps.NoBinding)
	return err
}
