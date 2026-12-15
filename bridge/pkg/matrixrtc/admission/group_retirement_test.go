package admission

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

func retirementFixture(t *testing.T) (*GroupGate, GroupConfig, []membership.Candidate, map[string]bool, time.Time) {
	t.Helper()
	member := func(user, device, tag string, k byte) GroupMember {
		return GroupMember{Peer: Peer{User: user, Device: device, Member: tag},
			Device: DeviceProof{User: user, Device: device, SigningKey: [32]byte{k}, IdentityKey: [32]byte{k + 1}, Confirmed: true}}
	}
	h, c := member(alice, "H", "human", 1), member(bridge, "CTL", "control", 3)
	g1, g2 := member("@g1:example.org", "A", "child-a", 5), member("@g2:example.org", "B", "child-b", 7)
	config := GroupConfig{CallID: "captured", Room: room, Slot: slot, Format: membership.MSC, FeedEpoch: 8, ProviderEpoch: 1<<32 | 1,
		Human: h, Controller: c, Ghosts: []GroupGhostBinding{{Participant: "one", ProviderDevice: "1", Ghost: g1}, {Participant: "two", ProviderDevice: "2", Ghost: g2}}}
	rows := make([]membership.Candidate, 0, 4)
	joined := map[string]bool{}
	for _, p := range []GroupMember{h, c, g1, g2} {
		row := actor(p.Peer.User, p.Peer.Device, p.Peer.Member, 0, membership.Decrypted)
		row.Published = []json.RawMessage{json.RawMessage(`{"type":"m.livekit","url":"wss://fixed.example.org"}`)}
		rows = append(rows, row)
		joined[p.Peer.User] = true
	}
	now := time.Now()
	initial := view(1, rows, nil)
	initial.ExpiresAt = now.Add(time.Minute)
	g, e := CaptureGroup(config, initial, joined, now)
	if e != nil {
		t.Fatal(e)
	}
	return g, config, rows, joined, now
}

func TestGroupRetirementAcceptsOnlyShrinkingObservedRosterAndNeitherEpochCanRevive(t *testing.T) {
	g, cfg, rows, joined, now := retirementFixture(t)
	r, e := g.BeginRetirement(cfg.ProviderEpoch, now)
	if e != nil || g.Live(cfg.ProviderEpoch, now) || r.OnlyOriginalPair(now) {
		t.Fatal("retiring generation still authorizes media or invented the original pair:", e)
	}
	for i, remaining := range []int{3, 2, 2} {
		var alternate []membership.Candidate
		if i != 2 {
			alternate = rows[2:3]
		}
		if e = r.Observe(view(uint64(i)+2, rows[:remaining], alternate), joined, now.Add(time.Millisecond)); e != nil {
			t.Fatal(e)
		}
		if r.OnlyOriginalPair(now.Add(time.Millisecond)) != (i == 2) {
			t.Fatal("readmitted pair while an exact prior child was still visible")
		}
	}
	if e = r.Observe(view(5, rows[:3], nil), joined, now.Add(2*time.Millisecond)); !errors.Is(e, ErrTopology) {
		t.Fatal("allowed a retired child to reappear:", e)
	}
	if r.OnlyOriginalPair(now.Add(3*time.Millisecond)) || g.Live(cfg.ProviderEpoch, now) {
		t.Fatal("terminal group or retreat resurrected")
	}
}

func TestGroupRetirementRejectsBothAnUnknownTransientAndAChangedOriginalPin(t *testing.T) {
	for _, scenario := range []string{"unknown alternate", "changed device", "changed transport", "observed gap", "wrong generation", "timeout"} {
		t.Run(scenario, func(t *testing.T) {
			g, cfg, rows, joined, now := retirementFixture(t)
			r, e := g.BeginRetirement(cfg.ProviderEpoch, now)
			if e != nil {
				t.Fatal(e)
			}
			next := view(2, append([]membership.Candidate(nil), rows[:2]...), nil)
			now = now.Add(time.Millisecond)
			switch scenario {
			case "unknown alternate":
				x := actor("@unexpected:example.org", "X", "unknown", 0, membership.Decrypted)
				next.Alternate = []membership.Candidate{x}
				joined[x.Sender] = true
			case "changed device":
				next.Primary[0].Device = "REPLACED"
			case "changed transport":
				next.Primary[0].Published = []json.RawMessage{json.RawMessage(`{"type":"m.livekit","url":"wss://different.example.org"}`)}
			case "observed gap":
				next.Revision = 3
			case "wrong generation":
				next.Epoch++
			case "timeout":
				now = now.Add(groupRetirementWindow)
			}
			if e = r.Observe(next, joined, now); e == nil || r.OnlyOriginalPair(now) {
				t.Fatal("unsafe retirement accepted")
			}
			if e = r.Observe(view(4, rows[:2], nil), joined, now); !errors.Is(e, ErrNoLiveViews) {
				t.Fatal("an apparently quiet view revived an invalid retirement:", e)
			}
		})
	}
}

func TestGroupRetirementExtendsOnlyOneIndependentlyProvedPairOffer(t *testing.T) {
	g, cfg, rows, joined, now := retirementFixture(t)
	retreat, e := g.BeginRetirement(cfg.ProviderEpoch, now)
	if e != nil || retreat.ReserveNextOffer(now.Add(time.Millisecond)) {
		t.Fatal("unobserved pair allowed a future offer:", e)
	}
	v := view(2, rows[:2], nil)
	v.ExpiresAt = now.Add(time.Minute)
	if e = retreat.Observe(v, joined, now.Add(5*time.Second)); e != nil {
		t.Fatal(e)
	}
	if !retreat.ReserveNextOffer(now.Add(5*time.Second)) || retreat.ReserveNextOffer(now.Add(6*time.Second)) {
		t.Fatal("exact pair did not authorize one and only one future offer")
	}
	if !retreat.Live(now.Add(16*time.Second)) || retreat.Live(now.Add(47*time.Second)) || g.Live(cfg.ProviderEpoch, now) {
		t.Fatal("offer window had an incorrect lifetime or revived prior media")
	}
}
