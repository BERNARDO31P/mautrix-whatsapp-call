package workeripc

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func resumeConnectedPair(ctx, task context.Context, ingress *GatewayIngress, wire *rtcwire.Peer, pause *gatewaySuspension, media connectedMedia, current func() bool) error {
	if err := activateResumedPair(ctx, task, ingress, pause, &media, current); err != nil {
		return err
	}
	return media.run(ctx, ingress, wire)
}

func recoveryGatewayFixture(t *testing.T) (*GatewayIngress, func(rtcwire.Message), func()) {
	t.Helper()
	server, client := net.Pipe()
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	_ = client.SetDeadline(time.Now().Add(5 * time.Second))
	from, to := rtcwire.NewPeer(server, server), rtcwire.NewPeer(client, client)
	waiting := make(chan struct{}, 64)
	g := startGateway(context.Background(), "call", func() (rtcwire.Message, error) {
		waiting <- struct{}{}
		return from.Read()
	}, func() { _ = server.Close() })
	t.Cleanup(g.Close)
	barrier := func() {
		t.Helper()
		select {
		case <-waiting:
		case <-time.After(time.Second):
			t.Fatal("gateway stopped reading the authenticated wire")
		}
	}
	barrier()
	if !g.advance(ingressBeforeDial, ingressConnected) {
		t.Fatal("could not connect gateway")
	}
	return g, func(m rtcwire.Message) {
		t.Helper()
		if m.CallID == "" {
			m.CallID = "call"
		}
		if err := to.Send(m); err != nil {
			t.Fatal(err)
		}
	}, barrier
}

func TestGatewayRecoveryDropsOldAndGapPayloadButKeepsCurrentControls(t *testing.T) {
	g, send, barrier := recoveryGatewayFixture(t)
	before := rtcwire.Message{Type: "whatsapp_video", Generation: 1, Data: []byte{0, 0, 1, 0x65}}
	after := before
	after.Generation = 2
	for i := 0; i < gatewayQueueCapacity; i++ {
		send(before)
		barrier()
	}
	// One more packet is blocked on the full queue. Suspending replaces
	// the queue and unblocks the only wire reader without losing the call.
	send(before)
	token, err := g.suspendPairMedia()
	if err != nil {
		t.Fatal(err)
	}
	barrier()
	if _, err := g.Read(context.Background()); !errors.Is(err, ErrGatewayMediaSuspended) {
		t.Fatalf("old media consumer got %v", err)
	}
	for i := 0; i < gatewayQueueCapacity*3; i++ {
		send(before)
		barrier()
	}
	for _, msg := range []rtcwire.Message{
		{Type: "whatsapp_audio_unmute"}, {Type: "whatsapp_audio_mute", Muted: true},
		{Type: "whatsapp_video_state", State: 1}, {Type: "whatsapp_video_state", State: 6},
		{Type: "whatsapp_video_state", State: 0},
	} {
		send(msg)
		barrier()
	}
	state, err := g.resumePairMedia(token)
	if err != nil || !state.AudioMuteKnown || !state.AudioMuted || !state.VideoStateKnown || state.VideoState != 6 {
		t.Fatalf("did not preserve latest direct controls and camera stop: %+v, %v", state, err)
	}
	if _, err := g.resumePairMedia(token); !errors.Is(err, ErrGatewayMediaSuspended) {
		t.Fatalf("accepted reused recovery control: %v", err)
	}
	send(after)
	barrier()
	get, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	m, err := g.Read(get)
	if err != nil || m.Generation != 2 {
		t.Fatalf("old or quarantined payload reached the new consumer, generation=%d err=%v", m.Generation, err)
	}
}

func TestGatewayRecoveryCannotSwallowHangupOrGroupTransactions(t *testing.T) {
	for _, scenario := range []struct {
		msg  rtcwire.Message
		want error
	}{
		{rtcwire.Message{Type: "hangup"}, ErrGatewayEnded},
		{rtcwire.Message{Type: "group_check", Group: true, Targets: []string{"1555000@s.whatsapp.net"}}, ErrGatewayProtocol},
	} {
		t.Run(scenario.msg.Type, func(t *testing.T) {
			g, send, _ := recoveryGatewayFixture(t)
			token, err := g.suspendPairMedia()
			if err != nil {
				t.Fatal(err)
			}
			send(scenario.msg)
			select {
			case <-g.Context().Done():
			case <-time.After(time.Second):
				t.Fatal("gateway swallowed control during transport gap")
			}
			if !errors.Is(g.failure(), scenario.want) {
				t.Fatal(g.failure())
			}
			if _, err := g.resumePairMedia(token); !errors.Is(err, ErrGatewayMediaSuspended) {
				t.Fatalf("ended gateway resumed: %v", err)
			}
		})
	}
}

func TestPairCutoverKeepsOriginalAnswerAndRejectsLostMatrixAuthority(t *testing.T) {
	for _, revoked := range []bool{true, false} {
		ctx, ingress, peer, wire := pipeConnected(t, "call")
		c := connectedFixtureConfig("call")
		c.answerAlreadySent = false
		original, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- c.run(original, ingress, peer) }()
		answer, err := rtcwire.Read(wire)
		if err != nil || answer.Type != "answer" {
			t.Fatalf("missing original answer: %v", err)
		}
		stop()
		<-done
		pause, err := ingress.suspendPairMedia()
		if err != nil {
			t.Fatal(err)
		}
		fresh := connectedFixtureConfig("call")
		fresh.audio = func(ctx context.Context, _ rtcwire.Message, current func() bool) error {
			_, err := peer.SendContextIfCurrent(ctx, rtcwire.Message{Type: "matrix_audio", CallID: "call", Data: connectedProviderFixture("whatsapp_audio").Data}, current)
			return err
		}
		go func() {
			done <- resumeConnectedPair(ctx, ctx, ingress, peer, pause, fresh, func() bool { return !revoked })
		}()
		if revoked {
			if err := <-done; !errors.Is(err, ErrConnectedMedia) {
				t.Fatalf("revoked membership resumed, err=%v", err)
			}
			if _, err := ingress.Read(ctx); !errors.Is(err, ErrGatewayMediaSuspended) {
				t.Fatalf("revoked handover enabled the fresh queue: %v", err)
			}
			continue
		}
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
		if err := rtcwire.Write(wire, connectedProviderFixture("whatsapp_audio")); err != nil {
			t.Fatal(err)
		}
		result, err := rtcwire.Read(wire)
		if err != nil || result.Type != "matrix_audio" {
			t.Fatalf("second answer or missing fresh media: %s %v", result.Type, err)
		}
		if err = rtcwire.Write(wire, rtcwire.Message{Type: "ended", CallID: "call"}); err != nil {
			t.Fatal(err)
		}
		if err = <-done; !errors.Is(err, ErrGatewayEnded) {
			t.Fatal(err)
		}
	}
}

func TestRepeatedRecoveryCutsOverNewGatewayQueuesWithoutDuplicateAnswer(t *testing.T) {
	ctx, ingress, peer, wire := pipeConnected(t, "call")
	first := connectedFixtureConfig("call")
	round, stopRound := context.WithCancel(ctx)
	defer stopRound()
	done := make(chan error, 1)
	go func() { done <- first.run(round, ingress, peer) }()
	m, err := rtcwire.Read(wire)
	if err != nil || m.Type != "answer" {
		t.Fatalf("missing original answer: %s %v", m.Type, err)
	}
	stopRound()
	<-done

	var old *gatewaySuspension
	for step := 0; step < 2; step++ {
		pause, err := ingress.suspendPairMedia()
		if err != nil {
			t.Fatal(err)
		}
		if old != nil {
			if _, err = ingress.resumePairMedia(old); !errors.Is(err, ErrGatewayMediaSuspended) {
				t.Fatalf("previous recovery token opened the current queue: %v", err)
			}
		}
		old = pause
		media := connectedFixtureConfig("call")
		media.audio = func(ctx context.Context, m rtcwire.Message, current func() bool) error {
			m.Type = "matrix_audio"
			_, err := peer.SendContextIfCurrent(ctx, m, current)
			return err
		}
		setup, cancelSetup := context.WithTimeout(ctx, time.Second)
		if err = activateResumedPair(ctx, setup, ingress, pause, &media, func() bool { return true }); err != nil {
			cancelSetup()
			t.Fatal(err)
		}
		cancelSetup()
		life, cancelLife := context.WithCancel(ctx)
		go func() { done <- media.run(life, ingress, peer) }()
		if err = rtcwire.Write(wire, connectedProviderFixture("whatsapp_audio")); err != nil {
			cancelLife()
			t.Fatal(err)
		}
		m, err = rtcwire.Read(wire)
		cancelLife()
		<-done
		if err != nil || m.Type != "matrix_audio" {
			t.Fatalf("round %d: duplicate answer or missing fresh media: %s %v", step, m.Type, err)
		}
	}
}
