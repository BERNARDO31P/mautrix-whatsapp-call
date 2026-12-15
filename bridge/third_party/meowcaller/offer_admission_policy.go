package meowcaller

import "strconv"

// An offline queue age of 30 seconds or more is no longer a live offer.
const staleOfferQueueTime = 30

func offerQueueAgeStale(raw string) bool {
	queued, err := strconv.ParseUint(raw, 10, 32)
	// ASSUMPTION: e counts queued seconds (0 on live delivery), as WA Web reads it into
	// queuedMs. A value shaped like a Unix timestamp would contradict that, so it never
	// marks an offer stale.
	return err == nil && queued >= staleOfferQueueTime && queued < maxPlausibleOfferQueueTime
}

// maxPlausibleOfferQueueTime is far beyond any offline-queue age (about 30 years);
// anything at or above it is not read as a queue time.
const maxPlausibleOfferQueueTime = 1_000_000_000

// An explicitly non-offer ACK cannot settle a pending outgoing offer.
// Preserve generic error ACK dialects, which still require exact correlation.
func offerErrorAckType(ackType string) bool {
	switch ackType {
	case "", "offer", "error", "reject", "nack":
		return true
	default:
		return false
	}
}
