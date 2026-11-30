package connector

import "time"

// Unknown is not equivalent to offline. Only documented Matrix states may
// change the owner's WhatsApp presence. WhatsApp has no separate idle state.
func matrixPresenceAvailable(state string) (available, known bool) {
	switch state {
	case "online":
		return true, true
	case "offline", "unavailable":
		return false, true
	default:
		return false, false
	}
}

func matrixPresenceOwner(configured, owner string, background bool) bool {
	return !background && configured != "" && configured == owner
}

// Exact opt-in only; never grant access with a wildcard or in background mode.
func matrixPresenceOwnerAllowed(legacy string, owners []string, owner string, background bool) bool {
	if background || owner == "" || owner[0] != '@' {
		return false
	}
	if matrixPresenceOwner(legacy, owner, false) {
		return true
	}
	for _, candidate := range owners {
		if candidate == owner {
			return true
		}
	}
	return false
}

// WhatsApp enforces contact and blacklist audiences server-side. Never
// change its privacy configuration or infer a permissive setting from absence.
func matrixPresencePrivacyAllows(online, lastSeen string) bool {
	if online == "all" {
		return true
	}
	if online != "match_last_seen" {
		return false
	}
	switch lastSeen {
	case "all", "contacts", "contact_blacklist":
		return true
	default:
		return false
	}
}

// A queued online announcement describes a recent action, not a durable
// state. Do not announce activity from an older socket or after a long delay.
// An unavailable request can still withdraw online state on the same socket.
type legacyPresenceRequest struct {
	available bool
	epoch     uint64
	created   time.Time
}

func (r legacyPresenceRequest) current(epoch uint64, now time.Time) bool {
	return r.epoch == epoch && !now.Before(r.created) && (!r.available || now.Sub(r.created) < 30*time.Second)
}

// An unavailable homeserver must not keep a linked account online forever.
func nativePresenceFresh(confirmed, now time.Time, maxAge time.Duration) bool {
	return !confirmed.IsZero() && !now.Before(confirmed) && now.Sub(confirmed) < maxAge
}
