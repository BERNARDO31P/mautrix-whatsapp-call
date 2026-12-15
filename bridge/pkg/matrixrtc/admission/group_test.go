package admission

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

func TestGroupAdmissionPinsProviderToExactMembersAndCannotResurrectAfterGap(t *testing.T) {
	construct := func(user, dev, member string, i byte) GroupMember {
		return GroupMember{Peer: Peer{User: user, Device: dev, Member: member}, Device: DeviceProof{
			User: user, Device: dev, Confirmed: true, SigningKey: [32]byte{i}, IdentityKey: [32]byte{i + 1},
		}}
	}
	human := construct("@human:example.invalid", "H", "human-join", 1)
	ctl := construct("@controller:example.invalid", "C", "control-join", 3)
	a := construct("@child:example.invalid", "G", "ghost-join", 5)
	const provider = uint64(7)<<32 | 3
	conf := GroupConfig{CallID: "call", Room: "!room:example.invalid", Slot: "m.call#room", Format: membership.MSC, FeedEpoch: 9, ProviderEpoch: provider,
		Human: human, Controller: ctl, Ghosts: []GroupGhostBinding{{Participant: "wa-1", ProviderDevice: "provider-A", Ghost: a}, {Participant: "wa-2", ProviderDevice: "provider-B", Ghost: a}}}
	makeRow := func(m GroupMember) membership.Candidate {
		return membership.Candidate{Room: conf.Room, Slot: conf.Slot, Sender: m.Peer.User, Device: m.Peer.Device, MemberID: m.Peer.Member,
			EventID: "$old", Application: "m.call", DeviceKind: membership.Decrypted}
	}
	joined := map[string]bool{human.Peer.User: true, ctl.Peer.User: true, a.Peer.User: true, "@unrelated-room-member:example.invalid": true}
	now := time.Now()
	view := Views{Epoch: 9, Revision: 1, ExpiresAt: now.Add(time.Minute), PrimarySeeded: true, AlternateSeeded: true, PrimaryLive: true, AlternateLive: true,
		RoomJoined: true, RoomEncrypted: true, SlotOpenForPerMemberCall: true, Primary: []membership.Candidate{makeRow(human), makeRow(ctl), makeRow(a)}}
	g, e := CaptureGroup(conf, view, joined, now)
	if e != nil {
		t.Fatal(e)
	}
	if !g.MatchesCall("call", conf.Room, conf.Slot, ctl.Peer.User, human.Peer.User, membership.MSC, provider, 2) {
		t.Fatal("missing pinned provider topology")
	}
	if m, ok := g.AuthorizeProvider(provider, "wa-1", "provider-A", now); !ok || m != a {
		t.Fatal("wrong ghost publication binding")
	}
	if _, ok := g.AuthorizeProvider(provider, "wa-1", "provider-B", now); ok {
		t.Fatal("slipped to other source under the same ghost")
	}
	view.Primary[2].EventID = "$refresh-of-same-exact-join"
	view.Revision++
	if e = g.Observe(view, joined, now); e != nil {
		t.Fatal("refresh of exact join should remain bound")
	}
	stale := view
	stale.Revision--
	stale.PrimaryLive = false
	if e = g.Observe(stale, joined, now); !errors.Is(e, ErrObsoleteView) || !g.Live(provider, now) {
		t.Fatal("stale observer revoked a newer live generation")
	}
	invalid := view
	invalid.Alternate = []membership.Candidate{makeRow(construct("@unknown:example.invalid", "X", "attacker-join", 7))}
	invalid.Revision++
	if e = g.Observe(invalid, joined, now); !errors.Is(e, ErrTopology) || g.Live(provider, now) {
		t.Fatal("alternate source with unrelated participant did not revoke group")
	}
	view.Revision = invalid.Revision + 1
	if e = g.Observe(view, joined, now); !errors.Is(e, ErrNoLiveViews) {
		t.Fatal("closed roster had its old epoch resurrected")
	}
}

func TestCapturedGroupDisallowsChangedAuthenticatedTransportEvenBeforeAnotherPacket(t *testing.T) {
	member := func(user, device, tag string, k byte) GroupMember {
		return GroupMember{Peer: Peer{User: user, Device: device, Member: tag},
			Device: DeviceProof{User: user, Device: device, SigningKey: [32]byte{k}, IdentityKey: [32]byte{k + 1}, Confirmed: true}}
	}
	human := member(alice, "A", "human", 1)
	control := member(bridge, "G", "controller", 3)
	child := member("@child:example.org", "C", "child", 5)
	c := GroupConfig{CallID: "call", Room: room, Slot: slot, Format: membership.MSC, FeedEpoch: 8, ProviderEpoch: 1<<32 | 1,
		Human: human, Controller: control, Ghosts: []GroupGhostBinding{{Participant: "WA", ProviderDevice: "dev", Ghost: child}}}
	rows := []membership.Candidate{
		actor(human.Peer.User, human.Peer.Device, human.Peer.Member, 0, membership.Decrypted),
		actor(control.Peer.User, control.Peer.Device, control.Peer.Member, 0, membership.Decrypted),
		actor(child.Peer.User, child.Peer.Device, child.Peer.Member, 0, membership.Decrypted),
	}
	rows[2].Published = []json.RawMessage{json.RawMessage(`{"type":"m.livekit","url":"wss://fixed.example.org"}`)}
	users := map[string]bool{alice: true, bridge: true, child.Peer.User: true}
	now := time.Now()
	g, e := CaptureGroup(c, view(1, rows, nil), users, now)
	if e != nil {
		t.Fatal(e)
	}
	rows[2].Published[0] = json.RawMessage(`{"type":"m.livekit","url":"wss://other.example.org"}`)
	if e = g.Observe(view(2, rows, nil), users, now); !errors.Is(e, ErrTopology) || g.Live(c.ProviderEpoch, now) {
		t.Fatal("child changed its authenticated transport without retiring the entire group", e)
	}
}
