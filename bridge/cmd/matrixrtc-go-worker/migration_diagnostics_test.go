//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"errors"
	"testing"
)

func TestLegacyDiagnosticKeepsTheRejectionAndReportsOnlyStageOrCounts(t *testing.T) {
	_, _, err := discoverLegacyPlans(context.Background(), issuePlan{}, nil, "", nil, legacyInventoryOps{})
	var report *legacyPreparationProblem
	if !errors.As(err, &report) || !errors.Is(err, errConfig) || report.Error() != "Go preparation stopped: invalid discovery scope." {
		t.Fatalf("invalid discovery failed without a safe diagnostic: %v", err)
	}
	report = &legacyPreparationProblem{stage: "coverage", ready: 58, matched: 57, routes: 114}
	if report.Error() != "Go preparation stopped: 57 of 58 native identities matched 114 verified routes." {
		t.Fatal("coverage diagnostic changed")
	}
}
