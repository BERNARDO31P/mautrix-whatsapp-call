package meowcaller

import (
	"testing"

	"github.com/purpshell/meowcaller/rtp"
	"go.mau.fi/whatsmeow/types"
)

func testGroupPickupReady(t *testing.T) (*engine, *engineCall) {
	t.Helper()
	e, c := testEngineWithOutgoingCall()
	m := e.calls[c.ID()]
	self, peer := creatorJID(), peerJID()
	self.Device, peer.Device = 2, 7
	m.group = true
	m.inviteSelfDevice = groupCallDevice{JID: self}
	m.groupInitialTargets = map[types.JID]struct{}{peer.ToNonAD(): {}}
	m.groupUpdate = &groupCallUpdate{
		CallID: c.ID(), TransactionID: 4,
		Participants: []groupCallParticipant{
			{JID: self.ToNonAD(), State: "connected", Devices: []groupCallDevice{{JID: self, PID: 1, HasPID: true}}},
			{JID: peer.ToNonAD(), State: "connected", Devices: []groupCallDevice{{JID: peer, PID: 0, HasPID: true}}},
		},
	}
	receiver := &participantAudioReceiver{userJID: peer.ToNonAD(), deviceJID: peer, pid: 0, hasPID: true}
	m.groupReceivers = &participantReceiveRegistry{
		hasGroupUpdate: true, hasEpoch: true, transactionID: 4,
		installedEpoch: installedGroupRawEpoch{transactionID: 4},
		byPID:          map[uint32]*participantAudioReceiver{0: receiver},
		byDeviceID:     map[string]*participantAudioReceiver{rtp.FormatE2ESrtpParticipantID(peer.String()): receiver},
	}
	c.markRelayReady()
	return e, m
}

func TestGroupPickupUsesInstalledProviderRosterBeforeAnyAudio(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*engine, *engineCall)
	}{
		{"current selected endpoint with PID zero", nil},
		{"relay not ready", func(_ *engine, m *engineCall) { m.call.relayReady = false }},
		{"seed roster", func(_ *engine, m *engineCall) { m.groupUpdate.TransactionID = 0 }},
		{"unrelated roster", func(_ *engine, m *engineCall) { m.groupUpdate.CallID = "OTHER" }},
		{"only retained prior epoch", func(_ *engine, m *engineCall) { m.groupReceivers.installedEpoch.transactionID-- }},
		{"rekey requested", func(_ *engine, m *engineCall) { m.groupUpdate.RekeyRequested = true }},
		{"invited not connected", func(_ *engine, m *engineCall) { m.groupUpdate.Participants[1].State = "invited" }},
		{"remote PID absent", func(_ *engine, m *engineCall) { m.groupUpdate.Participants[1].Devices[0].HasPID = false }},
		{"own device not admitted", func(_ *engine, m *engineCall) { m.groupUpdate.Participants[0].Devices[0].JID.Device++ }},
		{"remote not selected", func(_ *engine, m *engineCall) {
			m.groupInitialTargets = map[types.JID]struct{}{types.NewJID("900", types.HiddenUserServer): {}}
		}},
		{"PID maps to a different device", func(_ *engine, m *engineCall) { m.groupReceivers.byPID[0].deviceJID.Device++ }},
		{"registry retired", func(_ *engine, m *engineCall) { m.groupReceivers.retired = true }},
		{"link call has its own admission", func(_ *engine, m *engineCall) { m.linkCall = true }},
		{"owner replaced", func(e *engine, m *engineCall) { e.calls[m.call.ID()] = &engineCall{call: &Call{}} }},
		{"call ended", func(_ *engine, m *engineCall) { m.call.phase = CallPhaseEnded }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, m := testGroupPickupReady(t)
			if tc.change != nil {
				tc.change(e, m)
			}
			if m.call.mediaReady {
				t.Fatal("fixture unexpectedly decoded audio")
			}
			if got := m.call.GroupPeerReadyForPickup(); got != (tc.change == nil) {
				t.Fatalf("pickup=%t", got)
			}
		})
	}
}
