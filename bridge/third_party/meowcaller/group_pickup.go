package meowcaller

import "github.com/purpshell/meowcaller/rtp"

// GroupPeerReadyForPickup reports a selected remote WhatsApp group endpoint
// admitted to the exact call's current provider roster and installed epoch.
// Relay control must also have reached readiness; remote audio need not have
// arrived. This says nothing about Matrix membership or downstream playout.
func (c *Call) GroupPeerReadyForPickup() bool {
	if c == nil || c.eng == nil {
		return false
	}
	e := c.eng
	e.mu.Lock()
	defer e.mu.Unlock()
	m := e.mediaCallLocked(c.ID(), c)
	if m == nil || !m.group || m.linkCall || m.direction != CallDirectionOutgoing ||
		len(m.groupInitialTargets) == 0 || m.groupUpdate == nil || m.groupReceivers == nil ||
		m.groupUpdate.CallID != c.ID() || !c.RelayReady() {
		return false
	}
	current := m.groupUpdate
	self := m.inviteSelfDevice.JID
	if current.TransactionID == 0 || current.RekeyRequested || !linkRosterAdmitsDevice(*current, self) {
		return false
	}
	registry := m.groupReceivers
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	epoch := registry.participantMediaEpochLocked()
	// Only full same-transaction key installation is new positive pickup
	// evidence. A retained earlier media epoch is not an acknowledgement.
	if !epoch.Valid || epoch.RosterTransaction != current.TransactionID || epoch.KeyTransaction != current.TransactionID {
		return false
	}
	// Upstream provider captures distinguish connected + selected PID from
	// pending invitations. PID zero is valid; no activity/voice test is used.
	// https://github.com/purpshell/meowcaller/blob/a95ab63017f996313ca7e4cfbbfb96fead1717a7/datasheets/api-group-call-state.md
	for _, participant := range current.Participants {
		user := participant.JID.ToNonAD()
		if _, selected := m.groupInitialTargets[user]; !selected || user.IsEmpty() ||
			user == self.ToNonAD() || participant.State != "connected" {
			continue
		}
		for _, device := range participant.Devices {
			if device.JID.IsEmpty() || device.JID.ToNonAD() == self.ToNonAD() || !device.HasPID {
				continue
			}
			receiver := registry.byPID[device.PID]
			if receiver != nil && receiver == registry.byDeviceID[rtp.FormatE2ESrtpParticipantID(device.JID.String())] &&
				receiver.userJID.ToNonAD() == user && receiver.deviceJID == device.JID {
				return true
			}
		}
	}
	return false
}
