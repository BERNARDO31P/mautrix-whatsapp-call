package workeripc

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

type connectedFixture struct {
	run      func(context.Context, *GatewayIngress, *rtcwire.Peer) error
	closed   atomic.Int32
	closeErr error
}

func (c *connectedFixture) Run(ctx context.Context, g *GatewayIngress, p *rtcwire.Peer) error {
	return c.run(ctx, g, p)
}
func (c *connectedFixture) Close() error { c.closed.Add(1); return c.closeErr }

func openOutgoing(t *testing.T, req rtcwire.Message, b Backend) (net.Conn, <-chan error) {
	t.Helper()
	left, right := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(cancel)
	t.Cleanup(func() { _ = right.Close() })
	terminal := make(chan error, 1)
	go func() { terminal <- Frontend{CallsEnabled: true, Backend: b}.Serve(ctx, left) }()
	if err := right.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := rtcwire.Write(right, req); err != nil {
		t.Fatal(err)
	}
	return right, terminal
}

func TestOutgoingCallDoesNotJoinMatrixUntilProviderAcceptsAndKeysWereRechecked(t *testing.T) {
	f, setup := dialFixture(t)
	received := make(chan EarlyMediaState, 1)
	c := &connectedFixture{run: func(ctx context.Context, g *GatewayIngress, p *rtcwire.Peer) error {
		if err := p.SendContext(ctx, rtcwire.Message{CallID: f.request.CallID, Type: "matrix_audio_mute"}); err != nil {
			return err
		}
		_, err := g.Read(ctx)
		return err
	}}
	b := CallLoop{Outgoing: OutgoingHooks{
		Setup: func(context.Context, rtcwire.Message) (OutgoingSetup, error) { return setup, nil },
		Join: func(_ context.Context, lifetime context.Context, req rtcwire.Message, remote admission.Peer, proof trust.Result, early EarlyMediaState) (ConnectedCall, error) {
			if lifetime.Err() != nil || req.Video || !proof.Proof.Confirmed || remote.Member != f.request.MemberJoinID || f.visits != 2 {
				return nil, errors.New("outgoing call joined with stale proof or bad media selection")
			}
			received <- early
			return c, nil
		},
	}}
	wire, done := openOutgoing(t, f.request, b)
	msg, err := rtcwire.Read(wire)
	if err != nil || msg.Type != "dial" || msg.Intent != "audio" {
		t.Fatalf("missing authorized dial: %v %v", msg.Type, err)
	}
	select {
	case <-received:
		t.Fatal("joined before WhatsApp accepted")
	default:
	}
	for _, m := range []rtcwire.Message{
		{Type: "whatsapp_video_keyframe"}, {Type: "whatsapp_video_state", State: 6},
		{Type: "whatsapp_video_state", State: 0}, {Type: "whatsapp_audio_mute", Muted: true}, {Type: "whatsapp_answered"},
	} {
		m.CallID = f.request.CallID
		if err = rtcwire.Write(wire, m); err != nil {
			t.Fatal(err)
		}
	}
	msg, err = rtcwire.Read(wire)
	if err != nil || msg.Type != "matrix_audio_mute" {
		t.Fatal("connected stage was never entered")
	}
	if early := <-received; !early.AudioMuted || !early.VideoStateKnown || early.VideoState != 6 {
		t.Fatalf("setup media state was not retained: %+v", early)
	}
	if err = rtcwire.Write(wire, rtcwire.Message{CallID: f.request.CallID, Type: "ended"}); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil || c.closed.Load() != 1 {
		t.Fatalf("gateway terminal was not handled normally: %v", err)
	}
}

func TestOutgoingCallCancelsAPendingJoinAndPreservesCleanupFailure(t *testing.T) {
	f, setup := dialFixture(t)
	joining := make(chan struct{})
	var ran atomic.Bool
	cleanup := errors.New("slot cleanup needs reconciliation")
	c := &connectedFixture{run: func(context.Context, *GatewayIngress, *rtcwire.Peer) error { ran.Store(true); return nil }, closeErr: cleanup}
	b := CallLoop{Outgoing: OutgoingHooks{
		Setup: func(context.Context, rtcwire.Message) (OutgoingSetup, error) { return setup, nil },
		Join: func(task context.Context, _ context.Context, _ rtcwire.Message, _ admission.Peer, _ trust.Result, _ EarlyMediaState) (ConnectedCall, error) {
			close(joining)
			<-task.Done()
			return c, task.Err()
		},
	}}
	wire, done := openOutgoing(t, f.request, b)
	if m, err := rtcwire.Read(wire); err != nil || m.Type != "dial" {
		t.Fatal("lost dial")
	}
	if err := rtcwire.Write(wire, rtcwire.Message{Type: "whatsapp_answered", CallID: f.request.CallID}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-joining:
	case <-time.After(time.Second):
		t.Fatal("join did not start")
	}
	if err := rtcwire.Write(wire, rtcwire.Message{Type: "ended", CallID: f.request.CallID}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if ran.Load() || c.closed.Load() != 1 || !errors.Is(err, cleanup) {
			t.Fatalf("accepted or hid cleanup failure after cancel: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("gateway cancellation did not reach setup")
	}
}

func TestUnsolicitedPickupNeverOpensOutgoingCall(t *testing.T) {
	req := request("outgoing", "too-early")
	b := CallLoop{Outgoing: OutgoingHooks{
		Setup: func(ctx context.Context, _ rtcwire.Message) (OutgoingSetup, error) {
			<-ctx.Done()
			return OutgoingSetup{}, ctx.Err()
		},
		Join: func(context.Context, context.Context, rtcwire.Message, admission.Peer, trust.Result, EarlyMediaState) (ConnectedCall, error) {
			return nil, errors.New("unexpected room join")
		},
	}}
	wire, done := openOutgoing(t, req, b)
	if err := rtcwire.Write(wire, rtcwire.Message{CallID: req.CallID, Type: "whatsapp_answered"}); err != nil {
		t.Fatal(err)
	}
	if _, err := rtcwire.Read(wire); !errors.Is(err, io.EOF) {
		t.Fatalf("outgoing call emitted an unsolicited response: %v", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("setup did not cancel: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("unsolicited answer parked gateway")
	}
}

func TestOutgoingScopedJoinKeepsAdmissionOwnerUntilGatewayTerminates(t *testing.T) {
	f, setup := dialFixture(t)
	ready := make(chan struct{})
	gone := make(chan struct{})
	var initial context.Context
	b := CallLoop{Outgoing: OutgoingHooks{SetupScoped: func(task, lifetime context.Context, req rtcwire.Message) (OutgoingSetup, error) {
		initial = task
		context.AfterFunc(lifetime, func() { close(gone) })
		setup.Join = func(_ context.Context, owner context.Context, _ rtcwire.Message, _ admission.Peer, _ trust.Result, _ EarlyMediaState) (ConnectedCall, error) {
			if owner != lifetime || lifetime.Err() != nil || initial.Err() == nil {
				return nil, errors.New("join inherited an expired or different admission owner")
			}
			return &connectedFixture{run: func(ctx context.Context, g *GatewayIngress, _ *rtcwire.Peer) error {
				close(ready)
				_, e := g.Read(ctx)
				return e
			}}, nil
		}
		return setup, nil
	}}}
	wire, done := openOutgoing(t, f.request, b)
	if m, e := rtcwire.Read(wire); e != nil || m.Type != "dial" {
		t.Fatal(m.Type, e)
	}
	if e := rtcwire.Write(wire, rtcwire.Message{Type: "whatsapp_answered", CallID: f.request.CallID}); e != nil {
		t.Fatal(e)
	}
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("scoped join did not run")
	}
	select {
	case <-gone:
		t.Fatal("admission owner stopped before gateway")
	default:
	}
	if e := rtcwire.Write(wire, rtcwire.Message{Type: "ended", CallID: f.request.CallID}); e != nil {
		t.Fatal(e)
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	select {
	case <-gone:
	case <-time.After(time.Second):
		t.Fatal("admission watcher outlived gateway")
	}
}

// Model expiry during the final Matrix gate check before handing off to
// the separately timed join. A timeout notification need not run on time.
type controlledPickupDeadline struct {
	context.Context
	at time.Time
}

func (d *controlledPickupDeadline) Deadline() (time.Time, bool) { return d.at, true }

func TestProviderPickupDoesNotCommitAfterAbsoluteDeadline(t *testing.T) {
	f, setup := dialFixture(t)
	ctx := &controlledPickupDeadline{Context: context.Background(), at: time.Now().Add(time.Minute)}
	dial, err := setup.Prepare(ctx, f.request)
	if err != nil {
		t.Fatal(err)
	}
	queue := newGatewayQueue()
	queue.frames <- rtcwire.Message{Type: "whatsapp_answered", CallID: f.request.CallID}
	gateway := &GatewayIngress{ctx: context.Background(), queue: queue}
	var probe int
	dial.current = func() bool {
		probe++
		if probe == 2 {
			ctx.at = time.Now().Add(-time.Nanosecond)
		}
		return true
	}
	var early EarlyMediaState
	if err := awaitProviderAnswer(ctx, gateway, dial, &early, false); !errors.Is(err, ErrProviderPickup) {
		t.Fatalf("received acceptance was committed after deadline: %v", err)
	}
}

func TestProviderPickupReviewDoesNotDequeueOrCancelGateway(t *testing.T) {
	reviews := make(chan time.Time, 1)
	queue := newGatewayQueue()
	g := &GatewayIngress{ctx: context.Background(), queue: queue}
	reviews <- time.Now()
	if _, err := g.readWhile(context.Background(), reviews); !errors.Is(err, errGatewayReview) || !g.Live() {
		t.Fatalf("review ended gateway: %v", err)
	}
	queue.frames <- rtcwire.Message{Type: "whatsapp_answered"}
	if got, err := g.readWhile(context.Background(), reviews); err != nil || got.Type != "whatsapp_answered" {
		t.Fatalf("review lost the next pickup: %s %v", got.Type, err)
	}
}

// Exercise the existing connector wire shape for an exclusive link and the
// approved group shape shared by portal and ad-hoc calls. The connector
// chooses the provider operation; the worker must not reclassify either.
func TestOutgoingLinkAndAdHocGroupKeepTheirWireAndPickupSemantics(t *testing.T) {
	for _, mode := range []string{"link audio", "link video", "ad hoc group"} {
		t.Run(mode, func(t *testing.T) {
			f, setup := dialFixture(t)
			req := f.request
			switch mode {
			case "link audio", "link video":
				req.Peer, req.BridgeBotMXID, req.Intent = "call-link", req.GhostMXID, "audio"
				if mode == "link video" {
					req.Intent = "video"
				}
			case "ad hoc group":
				req.Group, req.GroupJID, req.BridgeBotMXID = true, "12345@g.us", req.GhostMXID
				req.Peer = req.GroupJID
			}
			wantVideo := mode == "link video"
			var checkedVideo bool
			setup.PrepareVideo = func(context.Context) error { checkedVideo = true; return nil }
			joined := make(chan EarlyMediaState, 1)
			connected := &connectedFixture{run: func(ctx context.Context, g *GatewayIngress, wire *rtcwire.Peer) error {
				if err := wire.SendContext(ctx, rtcwire.Message{Type: "answer", CallID: req.CallID}); err != nil {
					return err
				}
				_, err := g.Read(ctx)
				return err
			}}
			loop := CallLoop{Outgoing: OutgoingHooks{
				Setup: func(_ context.Context, actual rtcwire.Message) (OutgoingSetup, error) {
					if actual.Peer != req.Peer || actual.Group != req.Group || actual.GroupJID != req.GroupJID || actual.Intent != req.Intent {
						return OutgoingSetup{}, errors.New("outgoing mode was rewritten")
					}
					return setup, nil
				},
				Join: func(_ context.Context, _ context.Context, actual rtcwire.Message, remote admission.Peer, proof trust.Result, early EarlyMediaState) (ConnectedCall, error) {
					if actual.Peer != req.Peer || actual.Group != req.Group || actual.Video != wantVideo || checkedVideo != wantVideo || !proof.Proof.Confirmed || remote.Member != req.MemberJoinID {
						return nil, errors.New("wrong room or provider mode was admitted")
					}
					joined <- early
					return connected, nil
				},
			}}
			wire, done := openOutgoing(t, req, loop)
			msg, err := rtcwire.Read(wire)
			if err != nil || msg.Type != "dial" || msg.Video != wantVideo || (msg.Intent == "video") != wantVideo || msg.Peer != "" {
				t.Fatalf("wrong dial for %s: %+v %v", mode, msg, err)
			}
			select {
			case <-joined:
				t.Fatal("joined before provider pickup")
			default:
			}
			for _, m := range []rtcwire.Message{{Type: "whatsapp_video_keyframe"}, {Type: "whatsapp_video_state", State: 6}, {Type: "whatsapp_video_state", State: 0}, {Type: "whatsapp_answered"}} {
				m.CallID = req.CallID
				if err := rtcwire.Write(wire, m); err != nil {
					t.Fatal(err)
				}
			}
			if m, err := rtcwire.Read(wire); err != nil || m.Type != "answer" {
				t.Fatalf("pickup failed: %s %v", m.Type, err)
			}
			early := <-joined
			expected := 6
			if req.Group {
				expected = 0
			}
			if !early.VideoStateKnown || early.VideoState != expected {
				t.Fatalf("lost mode-specific early video state: %+v", early)
			}
			if err := rtcwire.Write(wire, rtcwire.Message{Type: "ended", CallID: req.CallID}); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil || connected.closed.Load() != 1 {
				t.Fatalf("terminal cleanup failed: %v", err)
			}
		})
	}
}
