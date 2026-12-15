//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import "context"

// preservedNativeIdentity records a native identity that had no currently
// usable route. It is explicitly not a Go profile or a device approval. Its
// original state is retained for rollback/future provisioning.
type preservedNativeIdentity struct {
	legacyReadyPair
	Reason string `json:"reason"`
}

func validateNativePartition(ready []legacyReadyPair, prepared []issueTarget, preserved []preservedNativeIdentity) bool {
	if len(ready) == 0 || len(ready) > 128 || len(prepared) == 0 || len(prepared)+len(preserved) != len(ready) {
		return false
	}
	unassigned := make(map[string]string, len(ready))
	for _, pair := range ready {
		if pair.User == "" || pair.Device == "" || unassigned[pair.User] != "" {
			return false
		}
		unassigned[pair.User] = pair.Device
	}
	take := func(pair legacyReadyPair) bool {
		if pair.User == "" || pair.Device == "" || unassigned[pair.User] != pair.Device {
			return false
		}
		delete(unassigned, pair.User)
		return true
	}
	for _, p := range prepared {
		if !take(legacyReadyPair{User: p.User, Device: p.FallbackDevice}) {
			return false
		}
	}
	for _, p := range preserved {
		// An unreadable/ambiguous database, interrupted query, missing
		// evidence, or unconfirmed trust is not a preservation exception.
		if (p.Reason != "no_matching_login" && p.Reason != "room_call_permissions") || !take(p.legacyReadyPair) {
			return false
		}
	}
	return len(unassigned) == 0
}

// stageNativePartition makes no filesystem changes and never adds a missing
// or unproven eligible profile to the preserved set. A single mismatched
// identity or uncertainty about a legacy room stops the entire plan.
func stageNativePartition(ctx context.Context, ready []legacyReadyPair, selected []issueTarget, progress map[string]legacyReviewProgress) ([]preservedNativeIdentity, error) {
	if ctx == nil || ctx.Err() != nil {
		return nil, errConfig
	}
	active := make(map[string]bool, len(selected))
	for _, profile := range selected {
		active[profile.User] = true
	}
	var preserved []preservedNativeIdentity
	for _, pair := range ready {
		if active[pair.User] {
			continue
		}
		var reason string
		switch progress[pair.User] {
		case reviewOwnerSeen:
			reason = "no_matching_login"
		case reviewLoginSeen:
			reason = "room_call_permissions"
		default:
			return nil, errConfig
		}
		preserved = append(preserved, preservedNativeIdentity{legacyReadyPair: pair, Reason: reason})
	}
	if !validateNativePartition(ready, selected, preserved) || ctx.Err() != nil {
		return nil, errConfig
	}
	return preserved, nil
}
