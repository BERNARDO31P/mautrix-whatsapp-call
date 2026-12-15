package meowcaller

import "go.mau.fi/whatsmeow/types"

// completeGroupSnapshot accepts only monotonic additions to a committed roster.
// Older transactions cannot change the roster or its relay allocation.
func completeGroupSnapshot(current, update groupCallUpdate) (groupCallUpdate, bool) {
	if !sameGroupSnapshotIdentity(current, update) {
		return current, false
	}
	completed := cloneGroupCallUpdate(current)
	changed := fillMissingGroupPIDs(&completed, update)
	// A join ACK may precede the rekey request in the same transaction.
	if update.RekeyRequested && !completed.RekeyRequested {
		completed.RekeyRequested = true
		changed = true
	}
	if update.Relay != nil && (current.Relay == nil || update.Relay.TransactionID > current.Relay.TransactionID) {
		completed.Relay = cloneGroupCallUpdate(groupCallUpdate{Relay: update.Relay}).Relay
		changed = true
	}
	return completed, changed
}

type rosterPIDClaim struct {
	owner types.JID
	pid   uint32
	count int
	valid bool
}

// Track every claim, including disconnected devices, so an ambiguous device
// or PID cannot be used to complete an existing connected device.
func rosterPIDClaims(roster groupCallUpdate) (map[types.JID]rosterPIDClaim, map[uint32]int) {
	claims := make(map[types.JID]rosterPIDClaim)
	pids := make(map[uint32]int)
	for _, participant := range roster.Participants {
		for _, device := range participant.Devices {
			claim := claims[device.JID]
			claim.count++
			claim.owner = participant.JID
			claim.pid = device.PID
			claim.valid = participant.State == "connected" && device.HasPID &&
				!device.JID.IsEmpty() && device.JID.User != "" && device.JID.ToNonAD() == participant.JID.ToNonAD()
			claims[device.JID] = claim
			if device.HasPID {
				pids[device.PID]++
			}
		}
	}
	return claims, pids
}

func fillMissingGroupPIDs(current *groupCallUpdate, update groupCallUpdate) bool {
	if current.TransactionID == 0 || current.TransactionID != update.TransactionID || current.CallID != update.CallID {
		return false
	}
	existing, held := rosterPIDClaims(*current)
	offered, offeredPIDs := rosterPIDClaims(update)
	changed := false
	for i := range current.Participants {
		participant := &current.Participants[i]
		if participant.State != "connected" {
			continue
		}
		for j := range participant.Devices {
			device := &participant.Devices[j]
			if device.HasPID || device.JID.IsEmpty() || device.JID.User == "" || device.JID.ToNonAD() != participant.JID.ToNonAD() {
				continue
			}
			old, next := existing[device.JID], offered[device.JID]
			if old.count != 1 || next.count != 1 || !next.valid || next.owner != participant.JID || offeredPIDs[next.pid] != 1 || held[next.pid] != 0 {
				continue
			}
			device.PID, device.HasPID = next.pid, true
			held[next.pid]++
			changed = true
		}
	}
	return changed
}

func sameGroupSnapshotIdentity(current, update groupCallUpdate) bool {
	return current.TransactionID != 0 && update.TransactionID == current.TransactionID &&
		current.CallID != "" && current.CallID == update.CallID &&
		(current.CallCreator.IsEmpty() || update.CallCreator.IsEmpty() || current.CallCreator == update.CallCreator) &&
		(current.GroupJID.IsEmpty() || update.GroupJID.IsEmpty() || current.GroupJID == update.GroupJID)
}

func rosterIdentitySnapshot(update groupCallUpdate) groupCallUpdate {
	out := groupCallUpdate{CallID: update.CallID, CallCreator: update.CallCreator, GroupJID: update.GroupJID, TransactionID: update.TransactionID}
	for _, participant := range update.Participants {
		p := groupCallParticipant{JID: participant.JID, State: participant.State}
		for _, device := range participant.Devices {
			p.Devices = append(p.Devices, groupCallDevice{JID: device.JID, PID: device.PID, HasPID: device.HasPID})
		}
		out.Participants = append(out.Participants, p)
	}
	return out
}
