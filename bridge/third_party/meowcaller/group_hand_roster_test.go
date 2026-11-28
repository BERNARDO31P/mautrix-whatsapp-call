package meowcaller

import (
	"testing"

	"github.com/purpshell/meowcaller/signaling"
	"go.mau.fi/whatsmeow/types"
)

func TestGroupHandConnectedPresenceAndGeneration(t *testing.T) {
	a := types.NewJID("100", types.HiddenUserServer)
	b := types.NewJID("200", types.HiddenUserServer)
	c := &Call{phase: CallPhaseActive}
	var callbacks []HandRaiseState
	c.OnHandRaise(func(state HandRaiseState) { callbacks = append(callbacks, state) })
	set := func(tx uint32, participants ...GroupCallParticipant) {
		c.setGroupState(GroupCallState{TransactionID: tx, Participants: participants})
	}
	connected := GroupCallParticipant{JID: a, State: "connected"}
	// Provider roster flags are not authoritative hand actions. A no-op lower
	// and an invalid raise must not allocate hand storage or notify listeners.
	set(1, GroupCallParticipant{JID: a, State: "connected", HandRaised: true})
	initial, _ := c.GroupState()
	if initial.Participants[0].HandRaised || c.handRaises != nil {
		t.Fatal("roster seed created a raised hand")
	}
	if !c.dispatchHandRaiseAt(HandRaiseState{Participant: a}, 1) ||
		c.dispatchHandRaiseAt(HandRaiseState{Participant: b, Raised: true}, 1) ||
		c.handRaises != nil || len(callbacks) != 0 {
		t.Fatal("no-op or invalid hand action allocated or notified")
	}
	afterNoop, _ := c.GroupState()
	if afterNoop.HandRevision != initial.HandRevision {
		t.Fatal("no-op changed hand revision")
	}
	if !c.dispatchHandRaiseAt(HandRaiseState{Participant: a, Raised: true}, 1) || len(callbacks) != 1 {
		t.Fatal("initial hand rejected")
	}
	first, ok := c.GroupState()
	if !ok || len(first.Participants) != 1 || !first.Participants[0].HandRaised || callbacks[0].Participant != a || !callbacks[0].Raised {
		t.Fatal("initial hand state or callback payload incorrect")
	}
	c.dispatchHandRaise(HandRaiseState{Participant: a, Raised: true})
	duplicate, _ := c.GroupState()
	if len(callbacks) != 1 || first.HandRevision != duplicate.HandRevision {
		t.Fatal("duplicate callback")
	}
	if c.dispatchHandRaiseAt(HandRaiseState{Participant: b, Raised: true}, 1) {
		t.Fatal("unknown participant")
	}
	set(2, connected)
	g, _ := c.GroupState()
	if !g.Participants[0].HandRaised || g.HandRevision <= duplicate.HandRevision {
		t.Fatal("refresh dropped hand or did not advance revision")
	}
	set(3, GroupCallParticipant{JID: a, State: "ringing"})
	g, _ = c.GroupState()
	if g.Participants[0].HandRaised || c.dispatchHandRaiseAt(HandRaiseState{Participant: a, Raised: true}, 3) {
		t.Fatal("disconnected hand retained")
	}
	set(4, connected)
	g, _ = c.GroupState()
	if g.Participants[0].HandRaised || c.dispatchHandRaiseAt(HandRaiseState{Participant: a, Raised: true}, 2) {
		t.Fatal("stale hand restored")
	}
	set(5, connected, connected)
	if c.dispatchHandRaiseAt(HandRaiseState{Participant: a, Raised: true}, 5) {
		t.Fatal("ambiguous participant")
	}
	set(6, connected)
	if !c.dispatchHandRaiseAt(HandRaiseState{Participant: a, Raised: true}, 6) {
		t.Fatal("new hand rejected")
	}
	set(7)
	set(8, connected)
	g, _ = c.GroupState()
	if g.Participants[0].HandRaised {
		t.Fatal("departed hand restored")
	}
	if len(callbacks) != 2 || callbacks[1].Participant != a || !callbacks[1].Raised {
		t.Fatalf("unexpected hand callbacks: %+v", callbacks)
	}
}
func TestGroupHandEnvelopeOwnership(t *testing.T) {
	eng, call, creator := testGroupEngine("GROUP")
	participant := types.NewJID("200", types.HiddenUserServer)
	call.setGroupState(GroupCallState{TransactionID: 1, Participants: []GroupCallParticipant{{JID: participant, State: "connected"}}})
	ev := &signaling.CallControlEnvelope{CallID: "GROUP", From: types.NewJID("GROUP", "call"), CallCreator: types.NewJID("999", types.HiddenUserServer), Participant: participant}
	eng.dispatchRemoteHandState(ev, true)
	g, _ := call.GroupState()
	if g.Participants[0].HandRaised {
		t.Fatal("wrong creator")
	}
	ev.CallCreator = creator
	ev.From = types.NewJID("999", types.HiddenUserServer)
	eng.dispatchRemoteHandState(ev, true)
	g, _ = call.GroupState()
	if g.Participants[0].HandRaised {
		t.Fatal("wrong sender")
	}
	ev.From = types.NewJID("GROUP", "call")
	eng.dispatchRemoteHandState(ev, true)
	g, _ = call.GroupState()
	if !g.Participants[0].HandRaised {
		t.Fatal("valid envelope rejected")
	}
}
