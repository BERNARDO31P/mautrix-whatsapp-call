package meowcaller

// Both transactions are monotonic within one call. A roster-only change
// must update subscriptions even when the allocation credentials do not rotate.
// The allocation mutex protects this state; commit only after a successful send.
type groupRelaySubscriptionOrder struct {
	initialized bool
	relayTx     uint32
	rosterTx    uint32
}

func (s groupRelaySubscriptionOrder) accepts(relayTx, rosterTx uint32) bool {
	if !s.initialized {
		return true
	}
	return relayTx >= s.relayTx && rosterTx >= s.rosterTx &&
		(relayTx > s.relayTx || rosterTx > s.rosterTx)
}

func (s *groupRelaySubscriptionOrder) commit(relayTx, rosterTx uint32) {
	*s = groupRelaySubscriptionOrder{initialized: true, relayTx: relayTx, rosterTx: rosterTx}
}

// Equal transaction completion may add missing PIDs, never remove or replace
// an already subscribed PID. The engine validates device identity separately.
func (s groupRelaySubscriptionOrder) acceptsCompletion(relayTx, rosterTx uint32, previous, next []uint32) bool {
	if !s.initialized || relayTx != s.relayTx || rosterTx != s.rosterTx || len(next) <= len(previous) {
		return false
	}
	set := make(map[uint32]struct{}, len(next))
	for _, pid := range next {
		if _, exists := set[pid]; exists {
			return false
		}
		set[pid] = struct{}{}
	}
	for _, pid := range previous {
		if _, exists := set[pid]; !exists {
			return false
		}
	}
	return true
}
