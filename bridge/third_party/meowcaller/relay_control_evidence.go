package meowcaller

// relayControlEvidence belongs to the receive loop. Consent is channel-scoped;
// allocation acknowledgement is additionally scoped to the submitted transaction.
// This is initial admission evidence, not a continuous bridge-facing readiness latch.
type relayControlEvidence struct {
	generation          uint64
	allocation          [12]byte
	allocationConfirmed bool
	consentConfirmed    bool
}

func (s *relayControlEvidence) observeGeneration(generation uint64) {
	if s.generation != generation {
		*s = relayControlEvidence{generation: generation}
	}
}

func (s *relayControlEvidence) acknowledgeAllocation(transaction [12]byte) bool {
	changed := !s.allocationConfirmed || s.allocation != transaction
	s.allocation = transaction
	s.allocationConfirmed = true
	return changed
}

func (s *relayControlEvidence) acknowledgeConsent() bool {
	changed := !s.consentConfirmed
	s.consentConfirmed = true
	return changed
}

func (s relayControlEvidence) ready(generation uint64, transaction [12]byte) bool {
	return s.generation == generation && relayControlReady(s.allocationConfirmed, s.consentConfirmed) &&
		s.allocation == transaction
}

// Both matched control acknowledgements are needed to establish relay readiness
// without authenticated peer media. Either acknowledgement may arrive first.
func relayControlReady(allocationConfirmed, consentConfirmed bool) bool {
	return allocationConfirmed && consentConfirmed
}
