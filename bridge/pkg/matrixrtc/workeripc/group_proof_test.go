package workeripc

import (
	"context"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

func TestGoGroupBindingRejectsProposalThatRepointsPreparedGhost(t *testing.T) {
	makeMember := func(user, device, member string, key byte) admission.GroupMember {
		return admission.GroupMember{Peer: admission.Peer{User: user, Device: device, Member: member}, Device: admission.DeviceProof{
			User: user, Device: device, SigningKey: [32]byte{key}, IdentityKey: [32]byte{key + 1}, Confirmed: true,
		}}
	}
	human := makeMember("@human:matrix.invalid", "human-device", "human-join", 1)
	controller := makeMember("@controller:matrix.invalid", "controller-device", "controller-join", 3)
	a := makeMember(testA.GhostMXID, "g-a", "a-join", 5)
	b := makeMember(testB.GhostMXID, "g-b", "b-join", 7)
	req := rtcwire.Message{Type: "incoming", CallID: "call-group", LoginID: "service-login", RoomID: "!room:matrix.invalid", SlotID: "m.call#room",
		Group: true, GroupJID: "123@g.us", Peer: "123@g.us", MembershipFormat: "msc", GhostMXID: controller.Peer.User, BridgeBotMXID: controller.Peer.User, ExpectedUserMXID: human.Peer.User}
	conf := admission.GroupConfig{CallID: req.CallID, Room: req.RoomID, Slot: req.SlotID, Format: membership.MSC, FeedEpoch: 2, ProviderEpoch: testGroupEpoch,
		Human: human, Controller: controller, Ghosts: []admission.GroupGhostBinding{{Participant: testA.ParticipantID, ProviderDevice: testA.Device, Ghost: a},
			{Participant: testB.ParticipantID, ProviderDevice: testB.Device, Ghost: b}}}
	now := time.Now()
	view := admission.Views{Epoch: conf.FeedEpoch, Revision: 1, ExpiresAt: now.Add(time.Minute), PrimarySeeded: true, AlternateSeeded: true,
		PrimaryLive: true, AlternateLive: true, RoomJoined: true, RoomEncrypted: true, SlotOpenForPerMemberCall: true}
	joined := map[string]bool{}
	for _, m := range []admission.GroupMember{human, controller, a, b} {
		view.Primary = append(view.Primary, membership.Candidate{Room: req.RoomID, Slot: req.SlotID, Sender: m.Peer.User, MemberID: m.Peer.Member,
			Device: m.Peer.Device, EventID: "$pinned", Application: "m.call", DeviceKind: membership.Decrypted})
		joined[m.Peer.User] = true
	}
	gate, e := admission.CaptureGroup(conf, view, joined, now)
	if e != nil {
		t.Fatal(e)
	}
	pub := func(user string) *boundedPublisherFixture {
		return &boundedPublisherFixture{id: user, accept: func(context.Context, rtcwire.Message, func() bool) error { return nil }}
	}
	pubs := map[string]GroupPublisher{testA.GhostMXID: pub(testA.GhostMXID), testB.GhostMXID: pub(testB.GhostMXID)}
	proposal := groupProbe("whatsapp_participant_roster", testA)
	proposal.ParticipantBindings = append(proposal.ParticipantBindings, testB)
	good, e := BindVerifiedGroupPublishers(req, proposal, gate, pubs, func() bool { return true })
	if e != nil || !good.Current() {
		t.Fatalf("exact authorized bindings failed: %v", e)
	}
	proposal.ParticipantBindings[0].GhostMXID, proposal.ParticipantBindings[1].GhostMXID = testB.GhostMXID, testA.GhostMXID
	if _, e = BindVerifiedGroupPublishers(req, proposal, gate, pubs, func() bool { return true }); e == nil {
		t.Fatal("provider proposal reassigned an already admitted member to a different ghost")
	}
	gate.Revoke()
	if good.Current() {
		t.Fatal("already captured publication proof survived a group membership revocation")
	}
}
