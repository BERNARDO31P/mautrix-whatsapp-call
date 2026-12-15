package meowcaller

import "go.mau.fi/whatsmeow/types"

func deviceOnlyRejection(reason string) bool {
	return reason == rejectReasonBusy || reason == rejectReasonEnc
}

// An account match is not enough: the exact device must be in the offer roster.
// In particular, do not guess across PN/LID identity spaces.
func otherRungDevices(devices []types.JID, answerer types.JID) ([]types.JID, bool) {
	if answerer.IsEmpty() {
		return nil, false
	}
	known := false
	for _, dev := range devices {
		if dev == answerer {
			known = true
			break
		}
	}
	if !known {
		return nil, false
	}
	seen := make(map[types.JID]bool, len(devices))
	var others []types.JID
	for _, dev := range devices {
		if dev == answerer || dev.IsEmpty() || dev.ToNonAD() != answerer.ToNonAD() || seen[dev] {
			continue
		}
		seen[dev] = true
		others = append(others, dev)
	}
	return others, true
}
