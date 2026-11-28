package meowcaller

import (
	"math/rand"
	"testing"

	"go.mau.fi/whatsmeow/types"
)

func TestGroupDeviceObservationsFollowExactConnectedRoster(t *testing.T) {
	p := types.NewJID("100", types.HiddenUserServer)
	a, b := p, p
	a.Device = 1
	b.Device = 2
	c := &Call{phase: CallPhaseActive}
	set := func(tx uint32, state string, pid uint32) {
		c.setGroupState(GroupCallState{TransactionID: tx, Participants: []GroupCallParticipant{{JID: p, State: state, Devices: []GroupCallDevice{{JID: a, HasPID: true, PID: pid}, {JID: b, HasPID: true, PID: 8}}}}})
	}
	set(1, "connected", 7)
	if c.observeGroupDeviceMedia(1, p, "video", "on") || !c.observeGroupDeviceMedia(1, a, "video", "on") || !c.observeGroupDeviceMedia(1, b, "mute_v2", "muted") {
		t.Fatal("device attribution")
	}
	g, ok := c.GroupState()
	if !ok || len(g.Participants) != 1 || len(g.Participants[0].Devices) != 2 {
		t.Fatal("expected two roster devices")
	}
	if g.Participants[0].Devices[0].Media.Camera != "on" || g.Participants[0].Devices[0].Media.Microphone != "" || g.Participants[0].Devices[1].Media.Microphone != "muted" || g.Participants[0].Devices[1].Media.Camera != "" {
		t.Fatal(g)
	}
	if !c.observeGroupDeviceMedia(1, a, "video", "on") {
		t.Fatal("duplicate observation rejected")
	}
	if unchanged, ok := c.GroupState(); !ok || unchanged.MediaRevision != g.MediaRevision {
		t.Fatal("duplicate observation changed the media revision")
	}
	g.Participants[0].Devices[0].Media.Camera = "off"
	set(2, "connected", 7)
	next, _ := c.GroupState()
	if next.Participants[0].Devices[0].Media.Camera != "on" || next.MediaRevision <= g.MediaRevision || c.observeGroupDeviceMedia(1, a, "video", "off") {
		t.Fatal(next)
	}
	set(3, "connected", 9)
	next, _ = c.GroupState()
	if next.Participants[0].Devices[0].Media.Camera != "" || next.Participants[0].Devices[1].Media.Microphone != "muted" {
		t.Fatal(next)
	}
	set(4, "ringing", 9)
	set(5, "connected", 9)
	next, _ = c.GroupState()
	if next.Participants[0].Devices[1].Media.Microphone != "" {
		t.Fatal(next)
	}
}

func TestGroupRosterIndexMatchesIndividualLookup(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	identities := []types.JID{{}, types.NewJID("100", types.HiddenUserServer), types.NewJID("200", types.HiddenUserServer), types.NewJID("100", types.DefaultUserServer), types.NewJID("300", "call")}
	for n := 0; n < 2000; n++ {
		g := GroupCallState{TransactionID: uint32(rng.Intn(3))}
		for i, count := 0, rng.Intn(9); i < count; i++ {
			p := GroupCallParticipant{JID: identities[rng.Intn(len(identities))], PN: identities[rng.Intn(len(identities))], State: []string{"connected", "ringing"}[rng.Intn(2)]}
			for j, count := 0, rng.Intn(5); j < count; j++ {
				jid := identities[rng.Intn(len(identities))]
				jid.Device = uint16(rng.Intn(3))
				p.Devices = append(p.Devices, GroupCallDevice{JID: jid})
			}
			g.Participants = append(g.Participants, p)
		}
		claims, positions := groupIdentityClaims(&g), groupMediaDevicePositions(&g)
		for _, key := range identities {
			if indexedConnectedHandParticipant(&g, claims, key) != connectedHandParticipant(&g, key) {
				t.Fatalf("identity lookup differs: %+v, %v", g, key)
			}
			for device := uint16(0); device < 3; device++ {
				jid := key
				jid.Device = device
				i, j, ok := groupMediaDeviceIndex(&g, jid)
				pos := positions[jid]
				if pos.valid != ok || (ok && (pos.participant != i || pos.device != j)) {
					t.Fatalf("device lookup differs: %+v, %v", g, jid)
				}
			}
		}
	}
}
