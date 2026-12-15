package meowcaller

import (
	"go.mau.fi/whatsmeow/types"
	"testing"
)

func completionFixture() (groupCallUpdate, groupCallUpdate) {
	a := types.NewADJID("100", 0, 1)
	b := types.NewADJID("200", 0, 2)
	current := groupCallUpdate{CallID: "group", TransactionID: 7, CallCreator: a.ToNonAD(), GroupJID: types.NewJID("123", types.GroupServer), Participants: []groupCallParticipant{
		{JID: a.ToNonAD(), State: "connected", Devices: []groupCallDevice{{JID: a, HasPID: true, PID: 1}}},
		{JID: b.ToNonAD(), State: "connected", Devices: []groupCallDevice{{JID: b}}},
	}}
	offered := cloneGroupCallUpdate(current)
	offered.Participants[1].Devices[0].PID = 2
	offered.Participants[1].Devices[0].HasPID = true
	return current, offered
}

func TestCompletionOnlyFillsMissingPID(t *testing.T) {
	current, offered := completionFixture()
	offered.Participants[0].Devices[0].PID = 3
	offered.Participants[0].Type = "changed"
	offered.Participants = append(offered.Participants, groupCallParticipant{JID: types.NewJID("300", types.DefaultUserServer), State: "connected"})
	got, ok := completeGroupSnapshot(current, offered)
	if !ok || len(got.Participants) != 2 || got.Participants[0].Devices[0].PID != 1 || got.Participants[0].Type != current.Participants[0].Type || !got.Participants[1].Devices[0].HasPID || got.Participants[1].Devices[0].PID != 2 || current.Participants[1].Devices[0].HasPID {
		t.Fatalf("invalid completion: %+v", got)
	}
	if _, ok := completeGroupSnapshot(got, offered); ok {
		t.Fatal("duplicate completion changed state")
	}
}

func TestCompletionRejectsAmbiguousOrStaleInputs(t *testing.T) {
	tests := map[string]func(*groupCallUpdate, *groupCallUpdate){
		"older transaction": func(c, o *groupCallUpdate) { o.TransactionID-- },
		"newer transaction": func(c, o *groupCallUpdate) { o.TransactionID++ },
		"different call":    func(c, o *groupCallUpdate) { o.CallID = "other" },
		"different creator": func(c, o *groupCallUpdate) { o.CallCreator = o.Participants[1].JID },
		"different group":   func(c, o *groupCallUpdate) { o.GroupJID = types.NewJID("456", types.GroupServer) },
		"duplicate offered device": func(c, o *groupCallUpdate) {
			o.Participants[1].Devices = append(o.Participants[1].Devices, o.Participants[1].Devices[0])
		},
		"duplicate committed device": func(c, o *groupCallUpdate) {
			c.Participants[1].Devices = append(c.Participants[1].Devices, c.Participants[1].Devices[0])
		},
		"duplicate offered PID": func(c, o *groupCallUpdate) { o.Participants[0].Devices[0].PID = 2 },
		"held PID": func(c, o *groupCallUpdate) {
			o.Participants[0].Devices[0].PID = 3
			o.Participants[1].Devices[0].PID = 1
		},
		"departed device":             func(c, o *groupCallUpdate) { c.Participants[1].State = "disconnected" },
		"disconnected offer":          func(c, o *groupCallUpdate) { o.Participants[1].State = "disconnected" },
		"different participant owner": func(c, o *groupCallUpdate) { o.Participants[1].JID = o.Participants[0].JID },
	}
	for name, modify := range tests {
		t.Run(name, func(t *testing.T) {
			current, offered := completionFixture()
			modify(&current, &offered)
			if _, ok := completeGroupSnapshot(current, offered); ok {
				t.Fatal("invalid completion accepted")
			}
		})
	}
}

func TestCompletionRelayOnlyUsesNewerSameTransactionAllocation(t *testing.T) {
	current, offered := completionFixture()
	offered.Participants = nil
	current.Relay = &groupCallRelay{TransactionID: 3, Key: []byte("old")}
	offered.Relay = &groupCallRelay{TransactionID: 4, Key: []byte("new")}
	got, ok := completeGroupSnapshot(current, offered)
	if !ok || got.Relay.TransactionID != 4 {
		t.Fatal("new allocation not applied")
	}
	offered.Relay.Key[0] = 0
	if string(got.Relay.Key) != "new" {
		t.Fatal("allocation aliases input")
	}
	offered.TransactionID--
	if _, ok := completeGroupSnapshot(current, offered); ok {
		t.Fatal("older roster changed allocation")
	}
}

func TestCompletionRekeyRequestIsMonotonic(t *testing.T) {
	current, offered := completionFixture()
	offered = cloneGroupCallUpdate(current)
	offered.RekeyRequested = true
	got, ok := completeGroupSnapshot(current, offered)
	if !ok || !got.RekeyRequested {
		t.Fatal("same-transaction rekey was lost")
	}
	if _, ok = completeGroupSnapshot(got, current); ok {
		t.Fatal("rekey request was cleared")
	}
}
