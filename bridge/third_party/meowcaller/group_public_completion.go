package meowcaller

// Only missing identities may be filled in a previously committed public roster.
// Reuse the shared PID policy rather than allowing arbitrary equal snapshots.
func completePublicGroupState(current, update GroupCallState) (GroupCallState, bool) {
	toRoster := func(state GroupCallState) groupCallUpdate {
		out := groupCallUpdate{CallID: "public", GroupJID: state.GroupJID, TransactionID: state.TransactionID, RekeyRequested: state.RekeyRequested}
		for _, participant := range state.Participants {
			p := groupCallParticipant{JID: participant.JID, State: participant.State}
			for _, device := range participant.Devices {
				p.Devices = append(p.Devices, groupCallDevice{JID: device.JID, PID: device.PID, HasPID: device.HasPID})
			}
			out.Participants = append(out.Participants, p)
		}
		return out
	}
	completed, changed := completeGroupSnapshot(toRoster(current), toRoster(update))
	if !changed {
		return current, false
	}
	out := cloneGroupCallState(current)
	out.RekeyRequested = completed.RekeyRequested
	for i := range completed.Participants {
		for j, device := range completed.Participants[i].Devices {
			out.Participants[i].Devices[j].PID = device.PID
			out.Participants[i].Devices[j].HasPID = device.HasPID
		}
	}
	return out, true
}
