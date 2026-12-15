package meowcaller

import "testing"

func TestRelayControlEvidenceGeneration(t *testing.T) {
	var s relayControlEvidence
	tx := [12]byte{1}
	s.acknowledgeAllocation(tx)
	if s.ready(0, tx) {
		t.Fatal("allocation alone is not ready")
	}
	s.observeGeneration(1)
	s.acknowledgeConsent()
	if s.ready(1, tx) || s.ready(0, tx) {
		t.Fatal("mixed generations became ready")
	}
	s.acknowledgeAllocation(tx)
	if !s.ready(1, tx) {
		t.Fatal("matching evidence not ready")
	}
	s.observeGeneration(1)
	if !s.ready(1, tx) {
		t.Fatal("same generation lost evidence")
	}
	s.observeGeneration(2)
	if s.ready(2, tx) {
		t.Fatal("replacement inherited evidence")
	}
}

func TestRelayControlEvidenceTransaction(t *testing.T) {
	var s relayControlEvidence
	first, next := [12]byte{1}, [12]byte{2}
	s.acknowledgeConsent()
	if !s.acknowledgeAllocation(first) || s.acknowledgeAllocation(first) || !s.ready(0, first) {
		t.Fatal("initial acknowledgement or duplicate tracking failed")
	}
	if s.ready(0, next) {
		t.Fatal("old allocation confirmed a new transaction")
	}
	if !s.acknowledgeAllocation(next) || !s.ready(0, next) || s.ready(0, first) {
		t.Fatal("new transaction evidence not reflected")
	}
}
