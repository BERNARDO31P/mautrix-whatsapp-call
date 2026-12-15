package workeripc

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

type backend struct {
	ready  func() bool
	handle func(context.Context, rtcwire.Message, *rtcwire.Peer) error
}

func (b backend) IncomingReady() bool { return b.ready() }
func (b backend) Handle(ctx context.Context, m rtcwire.Message, p *rtcwire.Peer) error {
	return b.handle(ctx, m, p)
}

func exchange(t *testing.T, f Frontend, input rtcwire.Message) (rtcwire.Message, error, error) {
	t.Helper()
	left, right := net.Pipe()
	defer right.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.Serve(ctx, left) }()
	if err := right.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	sendErr := rtcwire.Write(right, input)
	if sendErr != nil {
		t.Fatal(sendErr)
	}
	got, err := rtcwire.Read(right)
	select {
	case serveErr := <-done:
		return got, err, serveErr
	case <-ctx.Done():
		t.Fatal("frontend did not finish")
	}
	return rtcwire.Message{}, nil, nil
}

func request(direction, id string) rtcwire.Message {
	m := rtcwire.Message{Type: direction, CallID: id, LoginID: "fixture", RoomID: "!room:example.invalid", SlotID: "m.call#room", MembershipFormat: "msc", GhostMXID: "@ghost:example.invalid", ExpectedUserMXID: "@user:example.invalid", Peer: "123@s.whatsapp.net"}
	if direction == "outgoing" {
		m.Intent = "audio"
		m.ExpectedDevice = "DEVICE"
		m.ExpectedSigningKey, m.ExpectedIdentityKey = strings.Repeat("A", 43), strings.Repeat("A", 43)
	}
	return m
}

func TestHealthAndReadinessAreSeparateFromAdmission(t *testing.T) {
	calls, checks := 0, 0
	b := backend{ready: func() bool { checks++; return true }, handle: func(context.Context, rtcwire.Message, *rtcwire.Peer) error { calls++; return nil }}
	got, err, server := exchange(t, Frontend{Backend: b}, rtcwire.Message{Type: "ping", CallID: "health"})
	if err != nil || server != nil || got.Type != "pong" || checks != 0 || calls != 0 {
		t.Fatalf("wrong health result: %s %v %v", got.Type, err, server)
	}
	got, err, server = exchange(t, Frontend{Backend: b}, rtcwire.Message{Type: "ping", CallID: rtcwire.IncomingReadinessID})
	if err != nil || server != nil || got.Type != "error" || checks != 0 || calls != 0 {
		t.Fatal("disabled worker reported incoming readiness")
	}
	got, err, server = exchange(t, Frontend{CallsEnabled: true, Backend: b}, rtcwire.Message{Type: "ping", CallID: rtcwire.IncomingReadinessID})
	if err != nil || server != nil || got.Type != rtcwire.IncomingReady || checks != 1 || calls != 0 {
		t.Fatal("configured readiness started a call")
	}
}

func TestDisabledCallsDoNotConsumeAReplaySlotAndInvalidGroupIsNotDispatched(t *testing.T) {
	f := Frontend{Backend: backend{ready: func() bool { t.Fatal("readiness not requested"); return false }, handle: func(context.Context, rtcwire.Message, *rtcwire.Peer) error {
		t.Fatal("disabled call reached backend")
		return nil
	}}}
	for range 2 {
		for _, direction := range []string{"incoming", "outgoing"} {
			res, err, server := exchange(t, f, request(direction, "repeat"))
			if err != nil || server != nil || res.Type != "error" || res.CallID != "repeat" || res.Reason != "RTC calls disabled by configuration" {
				t.Fatalf("unexpected disabled result: %+v %v %v", res, err, server)
			}
		}
	}
	bad := request("incoming", "bad-group")
	bad.Group = true
	bad.GroupJID = "other@g.us"
	_, client, server := exchange(t, Frontend{CallsEnabled: true, Backend: f.Backend}, bad)
	if !errors.Is(client, io.EOF) || !errors.Is(server, ErrFirstFrame) {
		t.Fatalf("mismatched group request: %v %v", client, server)
	}
}

func TestExistingBridgeDecoderHandsTheValidatedRequestToTheBackend(t *testing.T) {
	sent := request("outgoing", "authorized-request")
	info := backend{ready: func() bool { return false }, handle: func(ctx context.Context, got rtcwire.Message, p *rtcwire.Peer) error {
		if got.CallID != sent.CallID || got.Intent != "audio" || got.ExpectedDevice != "DEVICE" {
			t.Fatal("call identity changed across Go wire")
		}
		// A synthetic reply proves dispatch, not that the optional Go
		// candidate has a live MatrixRTC backend.
		return p.SendContext(ctx, rtcwire.Message{Type: "error", CallID: got.CallID, Reason: "fixture reached backend"})
	}}
	got, err, server := exchange(t, Frontend{CallsEnabled: true, Backend: info}, sent)
	if err != nil || server != nil || got.Reason != "fixture reached backend" {
		t.Fatalf("dispatch failed: %v, %v, %+v", err, server, got)
	}
}

func TestGoCutoverReadinessIsNotGenericServiceHealth(t *testing.T) {
	b := backend{ready: func() bool { return true }}
	req := rtcwire.Message{Type: "ping", CallID: CutoverReadinessID}
	for _, tc := range []struct {
		calls bool
		ready func() bool
		want  string
	}{
		{false, func() bool { return true }, "error"},
		{true, nil, "error"},
		{true, func() bool { return false }, "error"},
		{true, func() bool { return true }, rtcwire.IncomingReady},
	} {
		got, err, server := exchange(t, Frontend{CallsEnabled: tc.calls, Backend: b, CutoverReady: tc.ready}, req)
		if err != nil || server != nil || got.Type != tc.want || got.CallID != req.CallID {
			t.Fatalf("cutover proof: %#v, read error %v, server error %v", got, err, server)
		}
	}
}

func TestCallLinkWireRequiresTheExclusiveConnectorReservationShape(t *testing.T) {
	good := request("outgoing", "reserved-link")
	good.Peer, good.BridgeBotMXID = "call-link", good.GhostMXID
	good.MemberEvent, good.MemberJoinID = "$approved", "original-join"
	dispatched := 0
	f := Frontend{CallsEnabled: true, Backend: backend{handle: func(ctx context.Context, m rtcwire.Message, p *rtcwire.Peer) error {
		dispatched++
		if m.Group || m.Peer != "call-link" || m.MemberEvent != "$approved" {
			t.Fatal("reserved call-link was dispatched as another call mode")
		}
		return p.SendContext(ctx, rtcwire.Message{Type: "error", CallID: m.CallID, Reason: "fixture reached backend"})
	}}}
	if reply, client, server := exchange(t, f, good); client != nil || server != nil || reply.Reason != "fixture reached backend" {
		t.Fatalf("exact link did not enter normal worker admission: %#v %v %v", reply, client, server)
	}
	for _, change := range []func(*rtcwire.Message){
		func(m *rtcwire.Message) { m.MemberEvent, m.MemberJoinID = "", "" },
		func(m *rtcwire.Message) { m.BridgeBotMXID = "@not-this-bot:example.invalid" },
		func(m *rtcwire.Message) { m.SlotID = "m.call#other" },
	} {
		bad := good
		change(&bad)
		if _, client, server := exchange(t, f, bad); !errors.Is(client, io.EOF) || !errors.Is(server, ErrFirstFrame) {
			t.Fatal("the worker accepted an invalid link reservation", client, server)
		}
	}
	if dispatched != 1 {
		t.Fatal("invalid link passed the worker frontend")
	}
}
