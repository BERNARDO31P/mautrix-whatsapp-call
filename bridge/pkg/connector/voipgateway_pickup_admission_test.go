package connector

import (
	"sync"
	"testing"
)

func TestRTCPickupCleanupArbitratesWithProviderSubmission(t *testing.T) {
	var untouched rtcPickupAttempt
	if untouched.retire() || untouched.begin() {
		t.Fatal("cleanup claimed an answer or permitted a late provider attempt")
	}
	var submitted rtcPickupAttempt
	if !submitted.begin() || submitted.begin() || !submitted.retire() || submitted.retire() {
		t.Fatal("provider pickup did not reserve exactly one terminal settlement")
	}
	for range 128 {
		var pending rtcPickupAttempt
		var began, started bool
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); began = pending.begin() }()
		go func() { defer wg.Done(); started = pending.retire() }()
		wg.Wait()
		if began != started || pending.begin() {
			t.Fatalf("cleanup disagreed with provider admission: began=%v started=%v", began, started)
		}
	}
}

func TestRTCPickupExplicitDeclineBeforeSubmissionIsNotAProviderHangup(t *testing.T) {
	var pending rtcPickupAttempt
	if !pending.claimUnansweredDecline() || pending.begin() || pending.retire() {
		t.Fatal("pending call did not reserve unanswered decline exactly once")
	}
	var admitted rtcPickupAttempt
	if !admitted.begin() || admitted.claimUnansweredDecline() || !admitted.retire() {
		t.Fatal("an ambiguous accepted pickup was routed to unanswered decline")
	}
}
