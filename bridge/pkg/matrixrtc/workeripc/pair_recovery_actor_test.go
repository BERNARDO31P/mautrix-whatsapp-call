//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestCallLinkRecoveryRequiresExactReservationAndFreshAudienceCheck(t *testing.T) {
	link := request("outgoing", "reserved-link")
	link.Peer, link.BridgeBotMXID = "call-link", link.GhostMXID
	link.MemberEvent, link.MemberJoinID = "$approved", "original-join"
	if !allowsPairRecovery(link, true) || allowsPairRecovery(link, false) {
		t.Fatal("exclusive link must be recoverable only with a room audience verifier")
	}
	for _, change := range []func(*rtcwire.Message){
		func(m *rtcwire.Message) { m.Group = true },
		func(m *rtcwire.Message) { m.GroupJID = "1@g.us" },
		func(m *rtcwire.Message) { m.Type = "incoming" },
		func(m *rtcwire.Message) { m.MemberJoinID = "" },
		func(m *rtcwire.Message) { m.BridgeBotMXID = "@other:example.invalid" },
		func(m *rtcwire.Message) { m.SlotID = "m.call#other" },
		func(m *rtcwire.Message) { m.ExpectedIdentityKey = "" },
	} {
		changed := link
		change(&changed)
		if allowsPairRecovery(changed, true) {
			t.Fatal("unscoped reservation allowed pair recovery")
		}
	}
	if hasGoVideoLanes(link) {
		t.Fatal("audio-only link gained a camera path from transport recovery")
	}
	link.Video = true
	if !allowsPairRecovery(link, true) || !hasGoVideoLanes(link) {
		t.Fatal("link with originally negotiated video lost its camera path")
	}
	direct := request("outgoing", "direct")
	if !allowsPairRecovery(direct, false) {
		t.Fatal("ordinary direct call incorrectly needs the call-link verifier")
	}
	direct.Group = true
	if allowsPairRecovery(direct, true) {
		t.Fatal("group portal widened into pair recovery")
	}
}

func TestAggregateTransportRecoveryRequiresItsOriginalLivePair(t *testing.T) {
	for _, direction := range []string{"incoming", "outgoing"} {
		t.Run(direction, func(t *testing.T) {
			req := request(direction, "approved-group")
			req.Group, req.GroupJID, req.Peer = true, "12345@g.us", "12345@g.us"
			var live atomic.Bool
			live.Store(true)
			f := newGroupHandoverFence(func() bool { return true }, live.Load)
			c := GoConnectedRoomConfig{Request: req, Joined: &JoinedGoRoom{plan: PreparedRoomPlan{handover: f}}}
			witness := f.pinAggregateRecovery()
			if !allowsConnectedPairRecovery(c, witness) {
				t.Fatal("verified aggregate portal cannot recover its SFU")
			}
			if !allowsConnectedPairRecovery(c, witness) || hasGoVideoLanes(req) {
				t.Fatal("audio-only group must not gain a camera")
			}
			c.Request.Video = true
			if !allowsConnectedPairRecovery(c, witness) || !hasGoVideoLanes(c.Request) {
				t.Fatal("negotiated group camera was lost")
			}
			c.GroupOperator = &GroupWireOperator{}
			if allowsConnectedPairRecovery(c, witness) {
				t.Fatal("independent publication accepted by the aggregate path")
			}
			c.GroupOperator = nil
			c.Request.Peer = "other@g.us"
			if allowsConnectedPairRecovery(c, witness) {
				t.Fatal("mismatched provider group recovered")
			}
			c.Request.Peer = req.Peer
			c.Joined.plan.handover = newGroupHandoverFence(func() bool { return true }, live.Load)
			if allowsConnectedPairRecovery(c, witness) {
				t.Fatal("witness rebound to another call fence")
			}
			c.Joined.plan.handover = f
			live.Store(false)
			if allowsConnectedPairRecovery(c, witness) {
				t.Fatal("transport recovered without observed Matrix admission")
			}
			live.Store(true)
			if allowsConnectedPairRecovery(c, witness) || allowsConnectedPairRecovery(c, f.pinAggregateRecovery()) {
				t.Fatal("a lost roster generation revived when the feed returned")
			}
		})
	}
}

func TestAggregateTransportWitnessRevokedByIndependentHandover(t *testing.T) {
	f := newGroupHandoverFence(func() bool { return true }, func() bool { return true })
	witness := f.pinAggregateRecovery()
	if !witness.current(f) {
		t.Fatal("missing starting authorization")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if !f.stage(ctx, func() bool { return true }) || !f.ownsController() {
		t.Fatal("resuming witness fixture failed to reach staging")
	}
	if witness.current(f) || f.pinAggregateRecovery().current(f) {
		t.Fatal("staging controller ownership issued aggregate media authority")
	}
	if !f.activateGroup(ctx, func() bool { return true }) || witness.current(f) {
		t.Fatal("independent activation did not revoke the previous pair")
	}
}

func TestAggregateGatewayResumesMediaAndInvitesOnSameCall(t *testing.T) {
	ctx, ingress, peer, wire := pipeConnected(t, "call")
	pause, err := ingress.suspendPairMedia()
	if err != nil {
		t.Fatal(err)
	}
	var live atomic.Bool
	live.Store(true)
	f := newGroupHandoverFence(func() bool { return true }, live.Load)
	w := f.pinAggregateRecovery()
	current := func() bool { return w.current(f) }
	cfg := connectedFixtureConfig("call")
	cfg.current = current
	cfg.inviteWitness = func() func() bool { return current }
	cfg.inviteLookup = func(_ context.Context, guard func() bool) error {
		if !guard() {
			return ErrUnverifiedPickup
		}
		return nil
	}
	cfg.audio = func(ctx context.Context, m rtcwire.Message, guard func() bool) error {
		m.Type = "matrix_audio"
		_, err := peer.SendContextIfCurrent(ctx, m, guard)
		return err
	}
	video := make(chan uint64, 1)
	cfg.video = func(_ context.Context, m rtcwire.Message, guard func() bool) error {
		if m.Type == "whatsapp_video" && guard() {
			video <- m.Generation
		}
		return nil
	}
	cfg.videoGap = func(context.Context, func() bool) error { return nil }
	done := make(chan error, 1)
	go func() { done <- resumeConnectedPair(ctx, ctx, ingress, peer, pause, cfg, current) }()
	for {
		ingress.mu.RLock()
		ready := ingress.queue != nil
		ingress.mu.RUnlock()
		if ready {
			break
		}
		if !waitHumanAudio(ctx, time.Millisecond) {
			t.Fatal(ctx.Err())
		}
	}
	for _, check := range []struct {
		send rtcwire.Message
		want string
	}{
		{connectedProviderFixture("whatsapp_audio"), "matrix_audio"},
		{rtcwire.Message{Type: "group_check", CallID: "call", Group: true, Targets: []string{"1555000@s.whatsapp.net"}}, "matrix_group_invite"},
	} {
		if err = rtcwire.Write(wire, check.send); err != nil {
			t.Fatal(err)
		}
		m, err := rtcwire.Read(wire)
		if err != nil || m.Type != check.want {
			t.Fatalf("duplicate answer, missing media or wrong invitation: %s %v", m.Type, err)
		}
	}
	if err = rtcwire.Write(wire, rtcwire.Message{Type: "whatsapp_video", CallID: "call", Generation: 42, Data: []byte{0, 0, 1, 0x65}}); err != nil {
		t.Fatal(err)
	}
	select {
	case generation := <-video:
		if generation != 42 {
			t.Fatalf("expected fresh video, got generation %d", generation)
		}
	case <-ctx.Done():
		t.Fatal("fresh group video did not arrive")
	}
	live.Store(false)
	select {
	case err = <-done:
		if !errors.Is(err, ErrConnectedMedia) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected exit after exact pair lost: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("forwarding did not stop when Matrix pair was lost")
	}
}
