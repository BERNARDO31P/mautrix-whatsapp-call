package admission

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

const (
	room   = "!rtc:example.invalid"
	slot   = "m.call#room"
	bridge = "@bridge:example.invalid"
	alice  = "@alice:example.invalid"
)

func config(format membership.Format) Config {
	return Config{Room: room, Slot: slot, Format: format, ControllerUser: bridge, ControllerDevice: "G", RemoteUser: alice, RemoteDevice: "A", FeedEpoch: 8}
}

func view(rev uint64, primary, alternate []membership.Candidate) Views {
	v := Views{Epoch: 8, Revision: rev, ExpiresAt: time.Now().Add(time.Minute), PrimarySeeded: true, AlternateSeeded: true, PrimaryLive: true, AlternateLive: true,
		RoomJoined: true, RoomEncrypted: true, SlotOpenForPerMemberCall: true}
	v.Primary, v.Alternate = primary, alternate
	return v
}

func actor(user, dev, memberID string, joinMS uint64, source membership.DeviceKind) membership.Candidate {
	return membership.Candidate{Room: room, Slot: slot, Sender: user, EventID: "$event", MemberID: memberID, StickyKey: memberID, Device: dev,
		DeviceKind: source, Application: "m.call", JoinedAtMS: joinMS}
}

var invite = Invitation{User: alice, Device: "A", EventID: "$event", JoinID: "alice-current", SigningKey: [32]byte{1}, IdentityKey: [32]byte{2}}
var proof = DeviceProof{User: alice, Device: "A", SigningKey: [32]byte{1}, IdentityKey: [32]byte{2}, Confirmed: true}

func newGate(t *testing.T, format membership.Format) *Gate {
	t.Helper()
	g, err := New(config(format))
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestBothLocalFeedsMustBeLiveAndBreakCannotBeDressedAsEmpty(t *testing.T) {
	g := newGate(t, membership.MSC)
	if !errors.Is(g.MayPresentIncomingRing(), ErrNoLiveViews) {
		t.Fatal("unseeded feeds treated as empty")
	}
	p := view(1, nil, nil)
	p.AlternateSeeded = false
	if !errors.Is(g.Observe(p), ErrNoLiveViews) {
		t.Fatal("alternate feed was not required")
	}
	if err := g.Observe(view(2, nil, nil)); err != nil || g.MayPresentIncomingRing() != nil {
		t.Fatalf("could not observe empty live slots: %v", err)
	}
	other := []membership.Candidate{actor("@unrelated:example.invalid", "X", "other", 0, membership.Decrypted)}
	if err := g.Observe(view(3, nil, other)); err != nil || !errors.Is(g.MayPresentIncomingRing(), ErrTopology) {
		t.Fatalf("alternate occupant was ignored: %v", err)
	}
	broken := view(4, nil, nil)
	broken.PrimaryLive = false
	if !errors.Is(g.Observe(broken), ErrNoLiveViews) {
		t.Fatal("lost view stayed healthy")
	}
	for _, candidate := range []Views{view(5, nil, nil), view(6, nil, nil)} {
		if !errors.Is(g.Observe(candidate), ErrNoLiveViews) || !errors.Is(g.MayPresentIncomingRing(), ErrNoLiveViews) {
			t.Fatal("obsolete call revived from a local snapshot")
		}
	}
}

func TestDialAcrossAsyncDeviceLookupMustStillUseOriginalViewAndPinnedKeys(t *testing.T) {
	g := newGate(t, membership.MSC)
	peer := actor(alice, "A", "alice-current", 0, membership.Decrypted)
	rows := []membership.Candidate{peer}
	if err := g.Observe(view(1, rows, rows)); err != nil {
		t.Fatal(err)
	}
	rows[0].Sender = "@replacement:example.invalid" // Cannot alter the snapshot through an alias.
	check, err := g.BeginDial(invite)
	if err != nil {
		t.Fatal(err)
	}
	wrong := proof
	wrong.SigningKey[31] = 9
	if _, err := g.FinishDial(check, wrong); !errors.Is(err, ErrDevice) {
		t.Fatal("changed key passed")
	}
	proofCopy := proof
	proofCopy.Confirmed = false
	if _, err := g.FinishDial(check, proofCopy); !errors.Is(err, ErrDevice) {
		t.Fatal("unconfirmed device passed")
	}
	want := Peer{alice, "A", "alice-current", 0}
	if got, err := g.FinishDial(check, proof); err != nil || got != want {
		t.Fatalf("valid pin was not returned: %+v, %v", got, err)
	}
	replacement := actor(alice, "A", "different-join", 0, membership.Decrypted)
	if err := g.Observe(view(2, []membership.Candidate{replacement}, nil)); !errors.Is(err, ErrTopology) {
		t.Fatal(err)
	}
	if _, err := g.FinishDial(check, proof); !errors.Is(err, ErrNoLiveViews) {
		t.Fatal("original asynchronous check authorized a later join")
	}
	if _, err := g.BeginDial(invite); !errors.Is(err, ErrNoLiveViews) {
		t.Fatal("replacement join substituted for the invited one")
	}
}

func TestLegacyReferenceNeedsGenerationAndMSCDoesNotUseClaimedMembership(t *testing.T) {
	legacy := newGate(t, membership.RoomState)
	peer := actor(alice, "A", alice+":A", 100, membership.Claimed)
	list := []membership.Candidate{peer}
	i := invite
	i.JoinID = peer.MemberID
	i.JoinMS = peer.JoinedAtMS
	if err := legacy.Observe(view(1, list, nil)); err != nil {
		t.Fatal(err)
	}
	check, err := legacy.BeginDial(i)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.FinishDial(check, proof); err != nil {
		t.Fatal(err)
	}
	sameMemberNewJoin := actor(alice, "A", peer.MemberID, 110, membership.Claimed)
	if err := legacy.Observe(view(2, []membership.Candidate{sameMemberNewJoin}, nil)); !errors.Is(err, ErrTopology) {
		t.Fatal(err)
	}
	if _, err := legacy.BeginDial(i); !errors.Is(err, ErrNoLiveViews) {
		t.Fatal("reused legacy member id passed without original timestamp")
	}
	strong := newGate(t, membership.MSC)
	list = []membership.Candidate{actor(alice, "A", "alice-current", 0, membership.Claimed)}
	if err := strong.Observe(view(1, list, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := strong.BeginDial(invite); !errors.Is(err, ErrTopology) {
		t.Fatal("strict MSC treated a claimed device as decrypted")
	}
}

func TestPairRejectsOtherMembershipInAlternativeView(t *testing.T) {
	g := newGate(t, membership.MSC)
	pair := []membership.Candidate{actor(bridge, "G", "own", 0, membership.Decrypted), actor(alice, "A", "alice-current", 0, membership.Decrypted)}
	own, remote := Peer{bridge, "G", "own", 0}, Peer{alice, "A", "alice-current", 0}
	if err := g.Observe(view(1, pair, pair)); err != nil || g.CheckPair(own, remote) != nil {
		t.Fatalf("valid pair did not pass: %v", err)
	}
	alternate := []membership.Candidate{pair[0], actor(alice, "A", "wrong-new-member", 0, membership.Decrypted)}
	if err := g.Observe(view(2, pair, alternate)); err != nil || !errors.Is(g.CheckPair(own, remote), ErrTopology) {
		t.Fatalf("unpinned alternate membership was tolerated: %v", err)
	}
	q := view(3, pair, pair)
	q.SlotOpenForPerMemberCall = false
	if err := g.Observe(q); err != nil || !errors.Is(g.CheckPair(own, remote), ErrTopology) {
		t.Fatalf("closed or incompatible slot kept an admitted pair: %v", err)
	}
}

func TestDirectRoomExclusiveCheckDoesNotInferMembershipFromAbsence(t *testing.T) {
	bot := "@bot:example.invalid"
	if !ExclusiveDM([]string{alice, bridge, bot}, alice, bridge, bot) {
		t.Fatal("configured bot and two members should match")
	}
	for _, joined := range [][]string{nil, {alice}, {alice, bot}, {alice, bridge, bot, bot}, {alice, bridge, "@unrelated:example.invalid"}} {
		if ExclusiveDM(joined, alice, bridge, bot) {
			t.Fatalf("not an exclusive DM: %v", joined)
		}
	}
}

func TestExpiredAdmissionCannotRunOnQuietFeedOrBeReseededInPlace(t *testing.T) {
	g := newGate(t, membership.MSC)
	if err := g.Observe(view(1, nil, nil)); err != nil {
		t.Fatal(err)
	}
	g.mu.Lock()
	g.view.expires = time.Now().Add(-time.Millisecond)
	g.mu.Unlock()
	if err := g.MayPresentIncomingRing(); !errors.Is(err, ErrNoLiveViews) {
		t.Fatal("expired local snapshot could start a ring")
	}
	if err := g.Observe(view(2, nil, nil)); !errors.Is(err, ErrNoLiveViews) {
		t.Fatal("old scope revived after losing its observation")
	}
}

func TestOutgoingPinSurvivesOnlyEquivalentRingingObservation(t *testing.T) {
	g := newGate(t, membership.MSC)
	p := actor(alice, "A", invite.JoinID, 0, membership.Decrypted)
	if err := g.Observe(view(1, []membership.Candidate{p}, nil)); err != nil {
		t.Fatal(err)
	}
	check, err := g.BeginDial(invite)
	if err != nil {
		t.Fatal(err)
	}
	p.EventID = "$refreshed"
	if err = g.Observe(view(2, []membership.Candidate{p}, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err = g.FinishDial(check, proof); !errors.Is(err, ErrObsoleteView) {
		t.Fatal("initial dial skipped its revision check")
	}
	if _, err = g.RecheckDial(check, proof); err != nil {
		t.Fatal("identical joined member did not survive ringing")
	}
	p.MemberID = "different-join"
	if err = g.Observe(view(3, []membership.Candidate{p}, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err = g.RecheckDial(check, proof); !errors.Is(err, ErrObsoleteView) {
		t.Fatal("replacement participant inherited dial permission")
	}
}

func TestOutgoingMediaPinsDialAndCannotReviveAfterTransientNewMembership(t *testing.T) {
	g := newGate(t, membership.MSC)
	pr := actor(alice, "A", "alice-current", 0, membership.Decrypted)
	lr := actor(bridge, "G", "bridge-original", 0, membership.Decrypted)
	remote := Peer{User: alice, Device: "A", Member: "alice-current"}
	local := Peer{User: bridge, Device: "G", Member: "bridge-original"}
	own := DeviceProof{User: bridge, Device: "G", SigningKey: [32]byte{7}, IdentityKey: [32]byte{8}, Confirmed: true}
	if err := g.Observe(view(1, []membership.Candidate{pr}, nil)); err != nil {
		t.Fatal(err)
	}
	check, err := g.BeginDial(invite)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = g.FinishDial(check, proof); err != nil {
		t.Fatal(err)
	}
	pair := []membership.Candidate{lr, pr}
	if err = g.Observe(view(2, pair, nil)); err != nil {
		t.Fatal(err)
	}
	changed := proof
	changed.IdentityKey[2] = 42
	if _, err = g.PinOutgoingMedia(local, remote, own, changed); !errors.Is(err, ErrDevice) {
		t.Fatalf("replacement key admitted: %v", err)
	}
	plan, err := g.PinOutgoingMedia(local, remote, own, proof)
	if err != nil || !plan.Live() {
		t.Fatalf("exact admitted media is unavailable: %v", err)
	}
	snap := plan.Snapshot()
	snap.Local.Peer.User = "foreign"
	snap.Peers[0].Device = changed
	if got := plan.Snapshot(); got.Local.Peer != local || got.Peers[0].Device != proof {
		t.Fatal("caller changed original recipient")
	}
	pr.EventID = "$new-same-membership"
	pair[1] = pr
	if err = g.Observe(view(3, pair, nil)); err != nil || !plan.Live() {
		t.Fatal("ordinary refresh lost authority", err)
	}
	wrong := pr
	wrong.MemberID = "new-membership"
	if err = g.Observe(view(4, []membership.Candidate{lr, wrong}, nil)); !errors.Is(err, ErrTopology) {
		t.Fatal("replaced join did not close bound gate", err)
	}
	// No media liveness check ran during the replacement view.
	if err = g.Observe(view(5, pair, nil)); !errors.Is(err, ErrNoLiveViews) || plan.Live() {
		t.Fatal("old media generation revived after replacement", err)
	}
}

func TestReadyDialCannotReviveAfterBriefExtraParticipantBeforeJoin(t *testing.T) {
	g := newGate(t, membership.MSC)
	original := actor(alice, "A", invite.JoinID, 0, membership.Decrypted)
	other := actor("@other:example.org", "Y", "other", 0, membership.Decrypted)
	pinned := []membership.Candidate{original}
	if e := g.Observe(view(1, pinned, nil)); e != nil {
		t.Fatal(e)
	}
	ch, e := g.BeginDial(invite)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = g.FinishDial(ch, proof); e != nil {
		t.Fatal(e)
	}
	if e = g.Observe(view(2, []membership.Candidate{original, other}, nil)); !errors.Is(e, ErrTopology) {
		t.Fatal(e)
	}
	if e = g.Observe(view(3, pinned, nil)); !errors.Is(e, ErrNoLiveViews) {
		t.Fatal("brief extra join revived dial", e)
	}
}

func TestIncomingRingPinIsLostEvenWhenBriefParticipantLeavesBeforeSend(t *testing.T) {
	c := config(membership.MSC)
	c.Incoming = true
	g, e := New(c)
	if e != nil {
		t.Fatal(e)
	}
	me := actor(bridge, "G", "local", 0, membership.Decrypted)
	if e = g.Observe(view(1, []membership.Candidate{me}, nil)); e != nil {
		t.Fatal(e)
	}
	current, e := g.PinOwnedRing(Peer{bridge, "G", "local", 0}, alice)
	if e != nil || !current() {
		t.Fatal(e)
	}
	o := actor(alice, "A", "other", 0, membership.Decrypted)
	if e = g.Observe(view(2, []membership.Candidate{me, o}, nil)); e != nil {
		t.Fatal(e)
	}
	if e = g.Observe(view(3, []membership.Candidate{me}, nil)); e != nil {
		t.Fatal(e)
	}
	if current() {
		t.Fatal("late ring admitted after a transient participant")
	}
	if _, e = g.PinOwnedRing(Peer{bridge, "G", "local", 0}, alice); !errors.Is(e, ErrTopology) {
		t.Fatal(e)
	}
}

func TestDialTransportOfferIsImmutableAndReplacementRevokesGeneration(t *testing.T) {
	g := newGate(t, membership.MSC)
	r := actor(alice, "A", invite.JoinID, 0, membership.Decrypted)
	r.Published = []json.RawMessage{json.RawMessage(`{"type":"m.livekit","url":"wss://local.test"}`)}
	if e := g.Observe(view(1, []membership.Candidate{r}, nil)); e != nil {
		t.Fatal(e)
	}
	check, e := g.BeginDial(invite)
	if e != nil {
		t.Fatal(e)
	}
	copy := check.ObservedTransports()
	copy[0][0] = '!'
	if check.ObservedTransports()[0][0] != '{' {
		t.Fatal("caller changed the signed transport snapshot")
	}
	peer, e := g.FinishDial(check, proof)
	if e != nil {
		t.Fatal(e)
	}
	r.Published[0] = json.RawMessage(`{ "url":"wss://local.test", "type":"m.livekit" }`)
	if e = g.Observe(view(2, []membership.Candidate{r}, nil)); e != nil {
		t.Fatal("semantic-equivalent transport refresh failed", e)
	}
	if _, e = g.PinnedDialTransports(peer); e != nil {
		t.Fatal(e)
	}
	r.Published[0] = json.RawMessage(`{"type":"m.livekit","url":"wss://unapproved.test"}`)
	if e = g.Observe(view(3, []membership.Candidate{r}, nil)); !errors.Is(e, ErrTopology) {
		t.Fatal("silent focus change accepted", e)
	}
}
