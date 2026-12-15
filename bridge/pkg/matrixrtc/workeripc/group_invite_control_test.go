package workeripc

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestGoGroupInviteRevalidatesExactCallerAndDropsRetiredGeneration(t *testing.T) {
	ctx, ingress, peer, wire := pipeConnected(t, "call")
	c := connectedFixtureConfig("call")
	var epoch atomic.Uint64
	epoch.Store(1)
	c.inviteWitness = func() func() bool {
		pin := epoch.Load()
		return func() bool { return epoch.Load() == pin }
	}
	first := make(chan struct{})
	proceed := make(chan struct{})
	var looked atomic.Uint64
	c.inviteLookup = func(ctx context.Context, current func() bool) error {
		if looked.Add(1) == 1 {
			close(first)
			select {
			case <-proceed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	gotAudio := make(chan struct{}, 1)
	c.audio = func(context.Context, rtcwire.Message, func() bool) error { gotAudio <- struct{}{}; return nil }
	done := make(chan error, 1)
	go func() { done <- c.run(ctx, ingress, peer) }()
	if m, err := rtcwire.Read(wire); err != nil || m.Type != "answer" {
		t.Fatal(m.Type, err)
	}
	send := func(typ string, targets ...string) {
		t.Helper()
		m := connectedProviderFixture(typ)
		m.Targets = targets
		if err := rtcwire.Write(wire, m); err != nil {
			t.Fatal(err)
		}
	}
	send("group_check", "old-target")
	select {
	case <-first:
	case <-ctx.Done():
		t.Fatal("invite lookup did not start", ctx.Err())
	}
	send("whatsapp_audio")
	select {
	case <-gotAudio:
	case <-ctx.Done():
		t.Fatal("network lookup stalled audio", ctx.Err())
	}
	epoch.Add(1)
	close(proceed)
	send("group_check", "new-target", "second-target")
	m, err := rtcwire.Read(wire)
	if err != nil || m.Type != "matrix_group_invite" || !slices.Equal(m.Targets, []string{"new-target", "second-target"}) || looked.Load() != 2 {
		t.Fatal(m.Type, m.Targets, looked.Load(), err)
	}
	send("ended")
	if err = <-done; !errors.Is(err, ErrGatewayEnded) {
		t.Fatal(err)
	}
}

func TestGoGroupInviteRefusesUnscopedAndChangedDevice(t *testing.T) {
	for _, scoped := range []bool{false, true} {
		ctx, ingress, peer, wire := pipeConnected(t, "call")
		c := connectedFixtureConfig("call")
		want := ErrGatewayProtocol
		if scoped {
			c.inviteWitness = func() func() bool { return func() bool { return true } }
			c.inviteLookup = func(context.Context, func() bool) error { return errors.New("replaced device keys") }
			want = errGroupInviteAuthority
		}
		done := make(chan error, 1)
		go func() { done <- c.run(ctx, ingress, peer) }()
		if m, err := rtcwire.Read(wire); err != nil || m.Type != "answer" {
			t.Fatal(m.Type, err)
		}
		if err := rtcwire.Write(wire, rtcwire.Message{Type: "group_check", CallID: "call", Targets: []string{"target"}}); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, want) {
			t.Fatal(scoped, err)
		}
	}
}
