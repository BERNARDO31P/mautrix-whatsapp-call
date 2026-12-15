package meowcaller

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/diag"
	"github.com/purpshell/meowcaller/rtp"
)

func TestVideoRtpDurationSamples(t *testing.T) {
	tests := []struct {
		name     string
		duration time.Duration
		want     uint32
	}{
		{name: "zero uses fallback", duration: 0, want: defaultVideoRtpStepSamples},
		{name: "negative uses fallback", duration: -time.Millisecond, want: defaultVideoRtpStepSamples},
		{name: "30 fps", duration: time.Second / 30, want: 3000},
		{name: "60 fps", duration: time.Second / 60, want: 1500},
		{name: "sub sample uses fallback", duration: time.Nanosecond, want: defaultVideoRtpStepSamples},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := videoRtpDurationSamples(tt.duration); got != tt.want {
				t.Fatalf("videoRtpDurationSamples(%s) = %d, want %d", tt.duration, got, tt.want)
			}
		})
	}
}

func TestVideoSenderStartsAtIDRAndUsesWhatsappHeaders(t *testing.T) {
	callKey := iota32()
	pipe, err := NewMediaPipeline(callKey, "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	sender := &videoSender{
		pipe:             pipe,
		stream:           rtp.NewVideoRtpStream(0x55667788, 4500),
		active:           true,
		keyframeRequired: true,
	}

	delta := []byte{0, 0, 0, 1, 0x41, 1, 2, 3}
	if packets := sender.protectAccessUnit(delta, 50*time.Millisecond); len(packets) != 0 {
		t.Fatalf("dependent frame produced %d packets before an IDR", len(packets))
	}

	idr := []byte{
		0, 0, 0, 1, 0x67, 0x42, 0, 0x1f,
		0, 0, 0, 1, 0x68, 0xce, 6, 0xe2,
		0, 0, 0, 1, 0x65, 1, 2, 3,
	}
	packets := sender.protectAccessUnit(idr, 50*time.Millisecond)
	if len(packets) != 1 {
		t.Fatalf("IDR produced %d packets, want one packed access-unit packet", len(packets))
	}
	receiver, err := NewMediaPipeline(callKey, "222222222222222:0@lid", "111111111111111:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatalf("receiver pipe: %v", err)
	}
	var depack rtp.H264Depacketizer
	var reconstructed []byte
	for i, packet := range packets {
		header, ok := rtp.ParseRtpHeader(packet)
		if !ok {
			t.Fatalf("packet %d has no RTP header", i)
		}
		wantHeaderSize := rtp.WhatsappVideoRtpHeaderSize
		if i == 0 {
			wantHeaderSize += 4
		}
		if n, ok := rtp.RtpHeaderByteLength(packet); !ok || n != wantHeaderSize {
			t.Fatalf("packet %d header length = (%d, %v), want (%d, true)", i, n, ok, wantHeaderSize)
		}
		if header.VideoExtension == nil || header.VideoExtension.MediaFrameInfo != rtp.VideoMediaFrameInfoIDR {
			t.Fatalf("packet %d video extension = %+v", i, header.VideoExtension)
		}
		_, payload, ok := receiver.UnprotectAudio(packet)
		if !ok {
			t.Fatalf("packet %d did not unprotect", i)
		}
		for _, nalu := range depack.Depacketize(payload) {
			reconstructed = append(reconstructed, 0, 0, 0, 1)
			reconstructed = append(reconstructed, nalu...)
		}
	}
	if !bytes.Equal(reconstructed, idr) {
		t.Fatalf("reconstructed access unit = %x, want %x", reconstructed, idr)
	}
}

func TestPackVideoAccessUnitPreservesNALsAndRecovery(t *testing.T) {
	for _, tc := range []struct {
		input, want     []byte
		requireIDR, idr bool
	}{
		{nil, nil, false, false},
		{[]byte{0, 0, 1, 9, 0xf0}, nil, false, false},
		{[]byte{0, 0, 1, 0x41, 1}, nil, true, false},
		{[]byte{0, 0, 1, 0x41, 1}, []byte{0x41, 1}, false, false},
		{[]byte{0, 0, 1, 9, 0xf0, 0, 0, 1, 0x67, 2, 0, 0, 0, 1, 0x65, 3}, []byte{0x67, 2, 0, 0, 0, 1, 0x65, 3}, true, true},
	} {
		got, idr := packVideoAccessUnit(tc.input, tc.requireIDR)
		if !bytes.Equal(got, tc.want) || idr != tc.idr {
			t.Fatalf("pack(%x, %t) = (%x, %t), want (%x, %t)", tc.input, tc.requireIDR, got, idr, tc.want, tc.idr)
		}
	}
}

func TestVideoSenderRecordsWireDiagnostics(t *testing.T) {
	dir := t.TempDir()
	rec, err := diag.NewRecorder(dir)
	if err != nil {
		t.Fatalf("recorder: %v", err)
	}
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	sender := &videoSender{
		pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500),
		callID: "test-call", active: true, keyframeRequired: true, diag: rec,
	}
	idr := []byte{0, 0, 0, 1, 0x65, 1, 2, 3}
	if packets := sender.protectAccessUnit(idr, 50*time.Millisecond); len(packets) != 1 {
		t.Fatalf("IDR produced %d packets, want 1", len(packets))
	}
	if err := rec.Close(); err != nil {
		t.Fatalf("close recorder: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "video_wire.jsonl"))
	if err != nil {
		t.Fatalf("read video wire diagnostics: %v", err)
	}
	text := string(data)
	for _, want := range []string{`"event":"access_unit"`, `"event":"packet"`, `"direction":"out"`, `"call_id":"test-call"`, `"header_hex":`, `"payload_bytes":`, `"protected_bytes":`} {
		if !strings.Contains(text, want) {
			t.Errorf("video wire diagnostics missing %s: %s", want, text)
		}
	}
	for _, forbidden := range []string{`"payload_hex":`, `"protected_hex":`, `"annexb_hex":`} {
		if strings.Contains(text, forbidden) {
			t.Errorf("video wire diagnostics exposed sensitive media in %s", text)
		}
	}
}

func TestVideoSenderGatesUpgradeUntilPeerAcceptance(t *testing.T) {
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	sender := &videoSender{pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500)}
	idr := []byte{0, 0, 0, 1, 0x65, 1, 2, 3}
	delta := []byte{0, 0, 0, 1, 0x41, 1, 2, 3}

	if packets := sender.protectAccessUnit(idr, 50*time.Millisecond); len(packets) != 0 {
		t.Fatalf("inactive sender produced %d packets", len(packets))
	}
	sender.enable(true)
	if packets := sender.protectAccessUnit(idr, 50*time.Millisecond); len(packets) != 0 {
		t.Fatalf("send-gated sender produced %d packets", len(packets))
	}
	sender.enable(false)
	if packets := sender.protectAccessUnit(delta, 50*time.Millisecond); len(packets) != 0 {
		t.Fatalf("ungated sender sent dependent frame before recovery IDR: %d packets", len(packets))
	}
	if packets := sender.protectAccessUnit(idr, 50*time.Millisecond); len(packets) == 0 {
		t.Fatal("ungated sender did not send recovery IDR")
	}
	sender.disable()
	if packets := sender.protectAccessUnit(idr, 50*time.Millisecond); len(packets) != 0 {
		t.Fatalf("disabled sender produced %d packets", len(packets))
	}
}

func TestMediaSrtcpSenderProtectsVideoReport(t *testing.T) {
	sender, err := newMediaSrtcpSender(iota32(), "111111111111111:0@lid", 0x55667788, true)
	if err != nil {
		t.Fatalf("sender: %v", err)
	}
	packet, err := sender.senderReport(rtp.RtcpSenderStats{
		PacketsSent:  3,
		OctetsSent:   400,
		RtpTimestamp: 90000,
	}, 1700000000000, nil)
	if err != nil {
		t.Fatalf("sender report: %v", err)
	}
	if kind := rtp.IsRtcpPacket(packet); !kind {
		t.Fatal("protected sender report is not classified as RTCP")
	}
	if len(packet) != 60+14 {
		t.Fatalf("protected report length = %d, want 74", len(packet))
	}
}

func TestMediaSrtcpReceiverRekeysForAnsweringDevice(t *testing.T) {
	callKey := iota32()
	const ssrc = 0x55667788
	receiver, err := newMediaSrtcpReceiver(callKey, "222222222222222:0@lid")
	if err != nil {
		t.Fatalf("receiver: %v", err)
	}
	sender, err := newMediaSrtcpSender(callKey, "222222222222222:7@lid", ssrc, true)
	if err != nil {
		t.Fatalf("sender: %v", err)
	}
	packet, err := sender.senderReport(rtp.RtcpSenderStats{PacketsSent: 1}, 1700000000000, nil)
	if err != nil {
		t.Fatalf("sender report: %v", err)
	}

	if err = receiver.rekey(callKey, "222222222222222:7@lid"); err != nil {
		t.Fatalf("rekey: %v", err)
	}
	if _, _, ok := receiver.unprotect(ssrc, packet); !ok {
		t.Fatal("rekeyed SRTCP receiver rejected answering-device report")
	}
}

func TestVideoSenderReportsDiscardedFrameAndRetiredProtection(t *testing.T) {
	idr := []byte{0, 0, 0, 1, 0x65, 1, 2, 3}
	sender := &videoSender{active: true}
	if err := sender.send(idr, 0); err != ErrVideoFrameDropped || !sender.keyframeRequired {
		t.Fatalf("missing relay must report a drop: %v", err)
	}
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatal(err)
	}
	sender.pipe = pipe
	sender.stream = rtp.NewVideoRtpStream(0x55667788, 4500)
	pipe.retire()
	if packets := sender.protectAccessUnit(idr, 0); len(packets) != 0 || !sender.keyframeRequired {
		t.Fatal("failed protection must not clear recovery gate")
	}
}

func TestRelayControlReadinessRequiresAllocationAndConsent(t *testing.T) {
	for _, tc := range []struct {
		allocation, consent, want bool
	}{
		{false, false, false},
		{true, false, false},
		{false, true, false},
		{true, true, true},
	} {
		if got := relayControlReady(tc.allocation, tc.consent); got != tc.want {
			t.Errorf("allocation=%v consent=%v: got %v want %v", tc.allocation, tc.consent, got, tc.want)
		}
	}
}

func TestPeerKeyframeRequestAsksForIDRWithoutGatingDeltas(t *testing.T) {
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	asked := 0
	sender := &videoSender{
		pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500),
		active: true, keyframeRequired: true, requestIDR: func() { asked++ },
	}
	idr := []byte{0, 0, 0, 1, 0x65, 1, 2, 3}
	delta := []byte{0, 0, 0, 1, 0x41, 1, 2, 3}
	if packets := sender.protectAccessUnit(idr, 50*time.Millisecond); len(packets) == 0 {
		t.Fatal("first IDR was not sent")
	}

	sender.peerRequestedKeyframe()
	if asked != 1 {
		t.Fatalf("source asked for %d IDRs, want 1", asked)
	}
	if packets := sender.protectAccessUnit(delta, 50*time.Millisecond); len(packets) == 0 {
		t.Fatal("a peer PLI held back the delta that follows it")
	}
}

type fakeVideoChannel struct {
	buffered uint64
	sent     int
}

func (c *fakeVideoChannel) Send(packet []byte) (int, error) {
	c.sent++
	return len(packet), nil
}

func (c *fakeVideoChannel) BufferedAmount() uint64 { return c.buffered }

func TestVideoSenderDropsWholeAccessUnitsWhileTheRelayIsCongested(t *testing.T) {
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	ch := &fakeVideoChannel{}
	asked := 0
	sender := &videoSender{
		pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500), ch: ch,
		active: true, keyframeRequired: true, requestIDR: func() { asked++ },
	}
	idr := []byte{0, 0, 0, 1, 0x65, 1, 2, 3}
	delta := []byte{0, 0, 0, 1, 0x41, 1, 2, 3}
	if err := sender.send(idr, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := sender.send(delta, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if ch.sent != 2 || asked != 0 {
		t.Fatalf("uncongested: sent %d packets, asked %d IDRs; want 2 and 0", ch.sent, asked)
	}

	ch.buffered = videoCongestionBufferedBytes + 1
	for i := 0; i < 2; i++ {
		if err := sender.send(delta, 50*time.Millisecond); err != ErrVideoFrameDropped {
			t.Fatalf("congestion must report a drop: %v", err)
		}
	}
	if ch.sent != 2 {
		t.Fatalf("congested channel was handed %d more packets", ch.sent-2)
	}
	if asked != 1 {
		t.Fatalf("congestion asked for %d IDRs, want 1", asked)
	}
	if err := sender.send(idr, 50*time.Millisecond); err != ErrVideoFrameDropped {
		t.Fatalf("congested IDR must report a drop: %v", err)
	}
	if ch.sent != 2 || asked != 2 {
		t.Fatalf("an IDR dropped to congestion: sent %d, asked %d; want 2 and 2", ch.sent, asked)
	}

	ch.buffered = 0
	if err := sender.send(delta, 50*time.Millisecond); err != ErrVideoFrameDropped {
		t.Fatalf("dependent delta must report a drop: %v", err)
	}
	if ch.sent != 2 {
		t.Fatal("a delta went out after a congestion drop, before an IDR")
	}
	if err := sender.send(idr, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := sender.send(delta, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if ch.sent != 4 {
		t.Fatalf("after the recovery IDR sent %d packets, want 4", ch.sent)
	}
}

func TestVideoSenderWaitsForAnIDRAfterARelayReconnect(t *testing.T) {
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	asked := 0
	sender := &videoSender{
		pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500),
		active: true, requestIDR: func() { asked++ },
	}
	delta := []byte{0, 0, 0, 1, 0x41, 1, 2, 3}
	sender.relayReconnected()
	if asked != 1 {
		t.Fatalf("source asked for %d IDRs after a reconnect, want 1", asked)
	}
	if packets := sender.protectAccessUnit(delta, 50*time.Millisecond); len(packets) != 0 {
		t.Fatal("a delta went to the new relay before an IDR")
	}
}

func TestVideoSenderGatesNewRelayBeforeMigrationCallback(t *testing.T) {
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatal(err)
	}
	old, next := newFakeRelayChannel(), newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{})
	defer link.Close()
	asked := 0
	sender := &videoSender{
		pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500), ch: link,
		active: true, keyframeRequired: true, requestIDR: func() { asked++ },
	}
	idr := []byte{0, 0, 0, 1, 0x65, 1, 2, 3}
	delta := []byte{0, 0, 0, 1, 0x41, 1, 2, 3}
	if err := sender.send(idr, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := link.swap(next, &relayEndpoint{}); err != nil {
		t.Fatal(err)
	}
	// Deliberately do not call relayReconnected: publication precedes its callback.
	if err := sender.send(delta, 50*time.Millisecond); err != ErrVideoFrameDropped || next.sentCount() != 0 || asked != 1 {
		t.Fatal("delta escaped recovery gate", err, next.sentCount(), asked)
	}
	if err := sender.send(idr, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := sender.send(delta, 50*time.Millisecond); err != nil || next.sentCount() != 2 {
		t.Fatal("new relay did not resume after IDR", err, next.sentCount())
	}
}

// Simulate a replacement after an accepted first fragment, without injecting
// a write error or invoking the migration notification callback.
type replaceAfterVideoPacket struct {
	*fakeRelayChannel
	replace func() error
}

func (c *replaceAfterVideoPacket) Send(packet []byte) (int, error) {
	n, err := c.fakeRelayChannel.Send(packet)
	if err == nil && c.replace != nil {
		replace := c.replace
		c.replace = nil
		if err := replace(); err != nil {
			return n, err
		}
	}
	return n, err
}

func TestVideoSenderDropsRemainingFragmentsOnRelayReplacement(t *testing.T) {
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	old := &replaceAfterVideoPacket{fakeRelayChannel: newFakeRelayChannel()}
	next := newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{})
	defer link.Close()
	old.replace = func() error { return link.swap(next, &relayEndpoint{}) }
	asked := 0
	sender := &videoSender{
		pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500), ch: link,
		mediaContext: ctx, cancelMedia: cancel, active: true, keyframeRequired: true,
		requestIDR: func() { asked++ },
	}
	idr := make([]byte, 5000)
	copy(idr, []byte{0, 0, 0, 1, 0x65})
	for i := 5; i < len(idr); i++ {
		idr[i] = 0x55
	}
	if err := sender.send(idr, 50*time.Millisecond); err != ErrVideoFrameDropped || ctx.Err() != nil || asked != 1 {
		t.Fatal("superseded access unit was not a recoverable drop", err, ctx.Err(), asked)
	}
	if old.sentCount() != 1 || next.sentCount() != 0 || sender.frame != 0 {
		t.Fatal("access unit crossed relay generations or was counted complete")
	}
	if err := sender.send([]byte{0, 0, 0, 1, 0x41, 1}, 50*time.Millisecond); err != ErrVideoFrameDropped || next.sentCount() != 0 {
		t.Fatal("delta escaped recovery gate", err)
	}
	if err := sender.send([]byte{0, 0, 0, 1, 0x65, 1}, 50*time.Millisecond); err != nil || next.sentCount() != 1 {
		t.Fatal("replacement recovery IDR failed", err)
	}
}

type controlChangeVideoChannel struct {
	fakeVideoChannel
	afterSend func()
}

func (c *controlChangeVideoChannel) Send(packet []byte) (int, error) {
	n, err := c.fakeVideoChannel.Send(packet)
	if c.afterSend != nil {
		c.afterSend()
	}
	return n, err
}

func TestVideoSenderChecksPublicationFenceBeforeEveryFragment(t *testing.T) {
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatal(err)
	}
	current := false
	ch := &controlChangeVideoChannel{afterSend: func() { current = false }}
	sender := &videoSender{
		pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500), ch: ch,
		active: true, keyframeRequired: true,
	}
	idr := make([]byte, 5000)
	copy(idr, []byte{0, 0, 0, 1, 0x65})
	for offset := 5; offset < len(idr); offset++ {
		idr[offset] = 0x55
	}
	haveAuthority := func() bool { return current }
	if err := sender.sendIfCurrent(idr, 50*time.Millisecond, haveAuthority); err != ErrVideoFrameDropped || ch.sent != 0 {
		t.Fatalf("stale frame began transmission: sends=%d, err=%v", ch.sent, err)
	}
	current = true
	if err := sender.sendIfCurrent(idr, 50*time.Millisecond, haveAuthority); err != ErrVideoFrameDropped || ch.sent != 1 || sender.frame != 0 {
		t.Fatalf("stale tail crossed a control: sends=%d completed=%d err=%v", ch.sent, sender.frame, err)
	}
	current = true
	ch.afterSend = nil
	delta := []byte{0, 0, 0, 1, 0x41, 1}
	if err := sender.sendIfCurrent(delta, 50*time.Millisecond, haveAuthority); err != ErrVideoFrameDropped || ch.sent != 1 {
		t.Fatalf("delta escaped partial-frame recovery: sends=%d, err=%v", ch.sent, err)
	}
	if err := sender.sendIfCurrent(idr, 50*time.Millisecond, haveAuthority); err != nil || ch.sent <= 1 || sender.frame != 1 {
		t.Fatalf("current recovery IDR failed: sends=%d completed=%d err=%v", ch.sent, sender.frame, err)
	}
}

type burstRelayChannel struct {
	*queuedRelayChannel
	afterSend func()
}

func (c *burstRelayChannel) Send(packet []byte) (int, error) {
	n, err := c.queuedRelayChannel.Send(packet)
	if c.afterSend != nil {
		onSend := c.afterSend
		c.afterSend = nil
		onSend()
	}
	return n, err
}

func TestVideoSenderRecoversAfterRelayBudgetFillsMidFrame(t *testing.T) {
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	channel := &burstRelayChannel{queuedRelayChannel: &queuedRelayChannel{fakeRelayChannel: newFakeRelayChannel()}}
	channel.afterSend = func() { channel.queued.Store(relayVideoQueueLimit) }
	link := newRelayLink(channel, &relayEndpoint{})
	defer link.Close()
	asked := 0
	sender := &videoSender{
		pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500), ch: link,
		mediaContext: ctx, cancelMedia: cancel, active: true, keyframeRequired: true,
		requestIDR: func() { asked++ },
	}
	idr := make([]byte, 5000)
	copy(idr, []byte{0, 0, 0, 1, 0x65})
	for i := 5; i < len(idr); i++ {
		idr[i] = 0x55
	}
	if err := sender.send(idr, 50*time.Millisecond); err != ErrVideoFrameDropped ||
		ctx.Err() != nil || asked != 1 || channel.sentCount() != 1 || sender.frame != 0 {
		t.Fatalf("partial video dispatch was not treated as a recoverable drop: %v", err)
	}
	channel.queued.Store(0)
	if err := sender.send([]byte{0, 0, 0, 1, 0x41, 1}, 50*time.Millisecond); err != ErrVideoFrameDropped || channel.sentCount() != 1 {
		t.Fatalf("delta escaped the recovery gate: %v", err)
	}
	if err := sender.send([]byte{0, 0, 0, 1, 0x65, 1}, 50*time.Millisecond); err != nil || channel.sentCount() != 2 {
		t.Fatalf("fresh IDR did not recover: %v", err)
	}
}

func TestOrientedVideoKeepsRotationOnEveryRTPFragment(t *testing.T) {
	pipe, err := NewMediaPipeline(iota32(), "111111111111111:0@lid", "222222222222222:0@lid", 0x55667788, FrameSamples)
	if err != nil {
		t.Fatal(err)
	}
	ch := newFakeRelayChannel()
	sender := &videoSender{
		pipe: pipe, stream: rtp.NewVideoRtpStream(0x55667788, 4500), ch: ch,
		active: true, keyframeRequired: true,
	}
	for orientation := 0; orientation < 4; orientation++ {
		for _, frame := range []struct{ nal, flags byte }{
			{0x65, rtp.VideoMediaFrameInfoIDR}, {0x41, rtp.VideoMediaFrameInfoDelta},
		} {
			before := ch.sentCount()
			unit := make([]byte, 4000)
			copy(unit, []byte{0, 0, 0, 1, frame.nal})
			for i := 5; i < len(unit); i++ {
				unit[i] = 0x55
			}
			if err := sender.sendOrientedIfCurrent(unit, 50*time.Millisecond, uint8(orientation), nil); err != nil {
				t.Fatal(err)
			}
			if ch.sentCount()-before < 2 {
				t.Fatal("fixture did not generate multiple RTP fragments")
			}
			for _, packet := range ch.sent[before:] {
				header, ok := rtp.ParseRtpHeader(packet)
				if !ok || header.VideoExtension == nil ||
					header.VideoExtension.DisplayOrientation() != orientation ||
					header.VideoExtension.MediaFrameInfo&^0x03 != frame.flags {
					t.Fatalf("expected RTP frame flags %#x and rotation %d: %+v", frame.flags, orientation, header.VideoExtension)
				}
			}
		}
	}
}
