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

func TestGroupCameraStoppedRequiresExactDeviceAndPreservesScreen(t *testing.T) {
	p := types.NewJID("123", types.HiddenUserServer)
	a, b := p, p
	a.Device, b.Device = 1, 2
	call := &Call{phase: CallPhaseActive}
	call.setGroupState(GroupCallState{TransactionID: 7, Participants: []GroupCallParticipant{
		{JID: p, State: "connected", Devices: []GroupCallDevice{{JID: a, HasPID: true, PID: 1}, {JID: b, HasPID: true, PID: 2}}},
	}})
	if call.GroupVideoWithdrawn(7, a, 1) {
		t.Fatal("unknown camera state was treated as stopped")
	}
	if !call.observeGroupDeviceMedia(7, b, "video", "off") || call.GroupVideoWithdrawn(7, a, 1) {
		t.Fatal("sibling device stopped the selected camera")
	}
	if !call.observeGroupDeviceMedia(7, a, "video", "off") || !call.GroupVideoWithdrawn(7, a, 1) ||
		call.GroupVideoWithdrawn(7, a, 2) || call.GroupVideoWithdrawn(6, a, 1) || call.GroupVideoWithdrawn(7, p, 1) {
		t.Fatal("explicit off was not scoped to the exact current roster device and PID")
	}
	call.mu.Lock()
	call.screenShares = map[types.JID]ScreenShareState{p: {Participant: p, Device: a, PID: 1, HasPID: true, Active: true}}
	call.mu.Unlock()
	if call.GroupVideoWithdrawn(7, a, 1) || !call.GroupVideoWithdrawn(7, b, 2) {
		t.Fatal("screen exception did not apply only to the sharing device")
	}
	call.mu.Lock()
	delete(call.screenShares, p)
	call.mu.Unlock()
	if !call.GroupVideoWithdrawn(7, a, 1) || !call.observeGroupDeviceMedia(7, a, "video", "on") || call.GroupVideoWithdrawn(7, a, 1) {
		t.Fatal("screen stop or camera restart failed")
	}
}

func TestGroupCameraWithdrawsOnAuthoritativeSourceReplacement(t *testing.T) {
	p, other := types.NewJID("100", types.HiddenUserServer), types.NewJID("200", types.HiddenUserServer)
	camera, remote := p, other
	camera.Device, remote.Device = 1, 1
	selected := GroupCallDevice{JID: camera, PID: 4, HasPID: true}
	existing := GroupCallDevice{JID: remote, PID: 5, HasPID: true}
	member := func(d GroupCallDevice) GroupCallParticipant {
		return GroupCallParticipant{JID: d.JID.ToNonAD(), State: "connected", Devices: []GroupCallDevice{d}}
	}
	for _, tc := range []struct {
		name     string
		tx       uint32
		roster   []GroupCallParticipant
		withdraw bool
	}{
		{"retained", 8, []GroupCallParticipant{member(selected), member(existing)}, false},
		{"left", 8, []GroupCallParticipant{member(existing)}, true},
		{"pid_replaced", 8, []GroupCallParticipant{member(GroupCallDevice{JID: camera, PID: 9, HasPID: true}), member(existing)}, true},
		{"pid_unknown", 8, []GroupCallParticipant{member(GroupCallDevice{JID: camera}), member(existing)}, false},
		{"empty", 8, nil, false},
		{"incomplete_remote", 8, []GroupCallParticipant{member(GroupCallDevice{JID: remote})}, false},
		{"older", 6, []GroupCallParticipant{member(existing)}, false},
		{"uncommitted_equal", 7, []GroupCallParticipant{member(existing)}, false},
		{"malformed_duplicate", 8, []GroupCallParticipant{member(existing), member(existing)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := &Call{phase: CallPhaseActive}
			call.setGroupState(GroupCallState{TransactionID: 7, Participants: []GroupCallParticipant{member(selected), member(existing)}})
			call.setGroupState(GroupCallState{TransactionID: tc.tx, Participants: tc.roster})
			if got := call.GroupVideoWithdrawn(7, camera, 4); got != tc.withdraw {
				t.Fatalf("camera withdrawn=%v, expected %v", got, tc.withdraw)
			}
		})
	}
}
