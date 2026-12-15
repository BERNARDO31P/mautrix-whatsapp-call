package workeripc

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func pipeConnected(t *testing.T, call string) (context.Context, *GatewayIngress, *rtcwire.Peer, net.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	left, right := net.Pipe()
	t.Cleanup(cancel)
	t.Cleanup(func() { left.Close(); right.Close() })
	if err := right.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	peer := rtcwire.NewPeer(left, left)
	ingress := startGateway(ctx, call, peer.Read, func() { _ = left.SetReadDeadline(time.Now()) })
	if !ingress.advance(ingressBeforeDial, ingressConnected) {
		t.Fatal("could not start ingress")
	}
	return ctx, ingress, peer, right
}

func connectedFixtureConfig(call string) connectedMedia {
	return connectedMedia{
		call: call, current: func() bool { return true }, startProof: func() bool { return true },
		audio:      func(context.Context, rtcwire.Message, func() bool) error { return nil },
		audioState: func(context.Context, bool, func() bool) error { return nil },
		uplink:     func(ctx context.Context, _ *rtcwire.Peer, _ func() bool) error { <-ctx.Done(); return ctx.Err() },
	}
}

func TestConnectedAnswerPrecedesMediaAndMuteFencesFrameAlreadyInEncoder(t *testing.T) {
	ctx, ingress, peer, wire := pipeConnected(t, "call")
	c := connectedFixtureConfig("call")
	started := make(chan func() bool, 1)
	allow := make(chan struct{})
	muteObserved := make(chan bool, 3)
	c.audioState = func(_ context.Context, muted bool, _ func() bool) error { muteObserved <- muted; return nil }
	c.audio = func(ctx context.Context, _ rtcwire.Message, guard func() bool) error {
		started <- guard
		select {
		case <-allow:
		case <-ctx.Done():
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- c.run(ctx, ingress, peer) }()
	msg, err := rtcwire.Read(wire)
	if err != nil || msg.Type != "answer" {
		t.Fatal(msg.Type, err)
	}
	if got := <-muteObserved; got {
		t.Fatal("started muted")
	}
	send := func(typ string) {
		t.Helper()
		if err := rtcwire.Write(wire, connectedProviderFixture(typ)); err != nil {
			t.Fatal(err)
		}
	}
	send("whatsapp_audio")
	var old func() bool
	select {
	case old = <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !old() {
		t.Fatal("encoder did not receive current generation")
	}
	send("whatsapp_audio_mute")
	for old() && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if old() {
		t.Fatal("muted queued audio remained eligible")
	}
	send("whatsapp_audio")
	close(allow)
	select {
	case got := <-muteObserved:
		if !got {
			t.Fatal("unmuted unexpectedly")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	send("whatsapp_audio_unmute")
	select {
	case got := <-muteObserved:
		if got {
			t.Fatal("unmute not applied")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if old() {
		t.Fatal("new unmute revived previously encoded audio")
	}
	send("ended")
	if err = <-done; !errors.Is(err, ErrGatewayEnded) {
		t.Fatal(err)
	}
}

func TestConnectedRejectsMissingPickupBeforeStartingAnyForwarder(t *testing.T) {
	ctx, ingress, peer, _ := pipeConnected(t, "call")
	c := connectedFixtureConfig("call")
	c.startProof = func() bool { return false }
	var ran atomic.Bool
	c.uplink = func(context.Context, *rtcwire.Peer, func() bool) error { ran.Store(true); return nil }
	if err := c.run(ctx, ingress, peer); !errors.Is(err, ErrConnectedMedia) || ran.Load() {
		t.Fatal(err)
	}
}

func TestConnectedVideoPressureRetiresInFlightPredictionWithoutBlockingAudio(t *testing.T) {
	ctx, ingress, peer, wire := pipeConnected(t, "call")
	c := connectedFixtureConfig("call")
	c.answerAlreadySent = true
	videoStarted := make(chan func() bool, 1)
	videoAllow := make(chan struct{})
	gap := make(chan struct{}, 1)
	gotAudio := make(chan struct{}, 1)
	c.video = func(ctx context.Context, _ rtcwire.Message, guard func() bool) error {
		select {
		case videoStarted <- guard:
		default:
		}
		select {
		case <-videoAllow:
		case <-ctx.Done():
		}
		return nil
	}
	c.videoGap = func(context.Context, func() bool) error { gap <- struct{}{}; return nil }
	c.audio = func(context.Context, rtcwire.Message, func() bool) error { gotAudio <- struct{}{}; return nil }
	done := make(chan error, 1)
	go func() { done <- c.run(ctx, ingress, peer) }()
	send := func(typ string) {
		t.Helper()
		if err := rtcwire.Write(wire, connectedProviderFixture(typ)); err != nil {
			t.Fatal(err)
		}
	}
	send("whatsapp_video")
	var old func() bool
	select {
	case old = <-videoStarted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i := 0; i < connectedMediaQueue+1; i++ {
		send("whatsapp_video")
	}
	send("whatsapp_audio")
	select {
	case <-gotAudio:
	case <-ctx.Done():
		t.Fatal("audio stalled behind video")
	}
	if old() {
		t.Fatal("video overflow left broken prediction authorized")
	}
	close(videoAllow)
	select {
	case <-gap:
	case <-ctx.Done():
		t.Fatal("video codec did not receive loss fence")
	}
	send("ended")
	if err := <-done; !errors.Is(err, ErrGatewayEnded) {
		t.Fatal(err)
	}
}

func connectedProviderFixture(typ string) rtcwire.Message {
	m := rtcwire.Message{CallID: "call", Type: typ}
	switch typ {
	case "whatsapp_audio_mute":
		m.Muted = true
	case "whatsapp_audio":
		m.Data, _ = rtcwire.EncodePCM(make([]float32, rtcwire.AudioSamples))
	case "whatsapp_video":
		m.Data = []byte{0, 0, 1, 0x65, 0x80}
		m.Generation = 1
	}
	return m
}

func TestConnectedCameraStopSurvivesLossyVideoQueue(t *testing.T) {
	ctx, ingress, peer, wire := pipeConnected(t, "call")
	c := connectedFixtureConfig("call")
	c.answerAlreadySent = true
	started := make(chan func() bool, 1)
	unblock := make(chan struct{})
	stopped := make(chan struct{}, 1)
	c.video = func(ctx context.Context, m rtcwire.Message, guard func() bool) error {
		if m.Type == "whatsapp_video_state" {
			if m.State == 6 && guard() {
				stopped <- struct{}{}
			}
			return nil
		}
		select {
		case started <- guard:
		default:
		}
		select {
		case <-unblock:
		case <-ctx.Done():
		}
		return nil
	}
	c.videoGap = func(context.Context, func() bool) error { return nil }
	done := make(chan error, 1)
	go func() { done <- c.run(ctx, ingress, peer) }()
	send := func(m rtcwire.Message) {
		t.Helper()
		if e := rtcwire.Write(wire, m); e != nil {
			t.Fatal(e)
		}
	}
	send(connectedProviderFixture("whatsapp_video"))
	var guard func() bool
	select {
	case guard = <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	send(rtcwire.Message{CallID: "call", Type: "whatsapp_video_state", State: 6})
	for i := 0; i < connectedMediaQueue+8; i++ {
		send(connectedProviderFixture("whatsapp_video"))
	}
	if guard() {
		t.Fatal("camera stop left the prior frame eligible")
	}
	close(unblock)
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("camera stop was lost in video pressure")
	}
	send(rtcwire.Message{CallID: "call", Type: "ended"})
	if err := <-done; !errors.Is(err, ErrGatewayEnded) {
		t.Fatal(err)
	}
}

func TestConnectedRekeyFencesEncodedAudioWithoutStoppingHumanUplink(t *testing.T) {
	ctx, ingress, peer, wire := pipeConnected(t, "call")
	c := connectedFixtureConfig("call")
	c.answerAlreadySent = true
	rekey := make(chan struct{})
	committed := make(chan struct{})
	states := make(chan func() bool, 4)
	sends := make(chan func() bool, 4)
	release := make(chan struct{})
	humanGuard := make(chan func() bool, 1)
	c.audioState = func(_ context.Context, _ bool, g func() bool) error { states <- g; return nil }
	c.audio = func(ctx context.Context, _ rtcwire.Message, g func() bool) error {
		sends <- g
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}
	c.uplink = func(ctx context.Context, _ *rtcwire.Peer, g func() bool) error {
		humanGuard <- g
		<-ctx.Done()
		return ctx.Err()
	}
	c.rekey = func(ctx context.Context, switchKey mediaCutover) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-rekey:
		}
		if e := switchKey(func() error { close(committed); return nil }); e != nil {
			return e
		}
		<-ctx.Done()
		return ctx.Err()
	}
	done := make(chan error, 1)
	go func() { done <- c.run(ctx, ingress, peer) }()
	one := <-states
	uplink := <-humanGuard
	send := func(m rtcwire.Message) {
		t.Helper()
		if e := rtcwire.Write(wire, m); e != nil {
			t.Fatal(e)
		}
	}
	send(connectedProviderFixture("whatsapp_audio"))
	old := <-sends
	if !old() || !one() || !uplink() {
		t.Fatal("old call was not initially live")
	}
	close(rekey)
	<-committed
	if old() || one() || !uplink() {
		t.Fatal("rotation left an old provider frame authorized or muted unrelated human uplink")
	}
	close(release)
	select {
	case next := <-states:
		if !next() {
			t.Fatal("new epoch not rebuilt")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	send(connectedProviderFixture("whatsapp_audio"))
	select {
	case next := <-sends:
		if !next() {
			t.Fatal("new frame has no current generation")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	send(rtcwire.Message{CallID: "call", Type: "ended"})
	if e := <-done; !errors.Is(e, ErrGatewayEnded) {
		t.Fatal(e)
	}
}

func TestConnectedGroupCutoverKeepsGatewayWithoutOldUplinkOrRekey(t *testing.T) {
	ctx, ingress, peer, wire := pipeConnected(t, "group")
	c := connectedFixtureConfig("group")
	c.answerAlreadySent = true
	c.pairLanes = newConnectedPairLanes()
	c.ownership = func() bool { return true }
	var original atomic.Bool
	original.Store(true)
	c.current = original.Load
	c.aggregate = original.Load
	guard := make(chan func() bool, 1)
	oldRotate := make(chan struct{})
	received := make(chan rtcwire.Message, 1)
	c.uplink = func(ctx context.Context, _ *rtcwire.Peer, g func() bool) error {
		guard <- g
		<-ctx.Done()
		return ctx.Err()
	}
	c.rekey = func(ctx context.Context, _ mediaCutover) error {
		close(oldRotate)
		<-ctx.Done()
		return errors.Join(ErrConnectedMedia, ctx.Err())
	}
	c.group = func(ctx context.Context, _ *rtcwire.Peer, input <-chan rtcwire.Message) error {
		select {
		case v := <-input:
			received <- v
		case <-ctx.Done():
			return ctx.Err()
		}
		<-ctx.Done()
		return ctx.Err()
	}
	result := make(chan error, 1)
	go func() { result <- c.run(ctx, ingress, peer) }()
	var oldGuard func() bool
	select {
	case oldGuard = <-guard:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-oldRotate:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !oldGuard() {
		t.Fatal("fixture did not start the pair")
	}
	if err := c.pairLanes.quiesce(ctx); err != nil {
		t.Fatal("old lanes did not cleanly retire", err)
	}
	original.Store(false)
	if oldGuard() {
		t.Fatal("the old human uplink still had wire authority")
	}
	if err := rtcwire.Write(wire, rtcwire.Message{Type: "whatsapp_participant_unavailable", CallID: "group", Group: true}); err != nil {
		t.Fatal(err)
	}
	select {
	case after := <-received:
		if after.Type != "whatsapp_participant_unavailable" {
			t.Fatal(after)
		}
	case err := <-result:
		t.Fatal("old cancellation ended the owning gateway:", err)
	case <-ctx.Done():
		t.Fatal("group frames did not reach group owner")
	}
	if err := rtcwire.Write(wire, rtcwire.Message{Type: "ended", CallID: "group"}); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, ErrGatewayEnded) {
		t.Fatal(err)
	}
}
