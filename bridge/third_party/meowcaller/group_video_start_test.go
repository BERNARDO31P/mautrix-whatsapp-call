package meowcaller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

func testEngineWithGroupCall(media string) (*engine, *Call, *[]waBinary.Node) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls["CID"]
	m.group = true
	m.from = types.NewJID("CID", "call")
	m.localVideo = false
	m.groupUpdate = &groupCallUpdate{CallID: "CID", Media: media}
	m.videoTx = &videoSender{}
	var sent []waBinary.Node
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, node)
		return nil
	}
	return eng, call, &sent
}

func TestGroupStartVideoAnnouncesEnabledWithoutUpgradeHandshake(t *testing.T) {
	eng, call, sent := testEngineWithGroupCall("video")
	if err := call.StartVideo(); err != nil {
		t.Fatalf("StartVideo: %v", err)
	}
	if len(*sent) != 1 {
		t.Fatalf("sent %d stanzas, want 1", len(*sent))
	}
	video := (*sent)[0].GetChildren()[0]
	if video.AttrGetter().Int("state") != signaling.VideoStateEnabled {
		t.Fatalf("group StartVideo sent state %v, want %d (enabled), not an upgrade request", video.Attrs["state"], signaling.VideoStateEnabled)
	}
	if to := (*sent)[0].AttrGetter().JID("to"); to.Server != "call" {
		t.Fatalf("group video state to %v, want the call JID", to)
	}
	if active, gated := senderVideoState(eng.calls["CID"].videoTx); !active || gated {
		t.Fatalf("group sender active:%v gated:%v, want active and ungated", active, gated)
	}
	if !call.IsSendingVideo() {
		t.Fatal("call not marked as sending video")
	}
}

func TestAudioGroupStartVideoIsRefused(t *testing.T) {
	_, call, sent := testEngineWithGroupCall("audio")
	if err := call.StartVideo(); err != ErrGroupVideoUnavailable {
		t.Fatalf("audio group did not report unavailable video: %v", err)
	}
	if call.State() == CallPhaseEnded {
		t.Fatal("unavailable camera ended the group audio call")
	}
	if len(*sent) != 0 {
		t.Fatalf("audio group StartVideo sent %d stanzas", len(*sent))
	}
}

func TestGroupCameraEnableFailureLeavesSenderDisabled(t *testing.T) {
	eng, call, _ := testEngineWithGroupCall("video")
	eng.sendCallNode = func(context.Context, waBinary.Node) error { return errors.New("send failed") }
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := eng.transitionVideoContext(ctx, call.ID(), call, signaling.VideoStateUpgradeRequestV2, 0, 0); err == nil {
		t.Fatal("failed enable returned success")
	}
	if active, gated := senderVideoState(eng.calls[call.ID()].videoTx); active || gated || call.IsSendingVideo() {
		t.Fatal("failed enable left camera active")
	}
}

func TestGroupCameraActivationRespectsCancellation(t *testing.T) {
	eng, call, sent := testEngineWithGroupCall("video")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := eng.transitionVideoContext(ctx, call.ID(), call, signaling.VideoStateUpgradeRequestV2, 0, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if len(*sent) != 0 || call.IsSendingVideo() {
		t.Fatal("cancelled camera activation sent video")
	}
}

func TestGroupCameraActivationDoesNotReacquireGate(t *testing.T) {
	eng, call, sent := testEngineWithGroupCall("video")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- eng.transitionVideoContext(ctx, call.ID(), call, signaling.VideoStateUpgradeRequestV2, 0, 0)
	}()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("camera control gate was acquired recursively")
	}
	if len(*sent) != 1 {
		t.Fatalf("sent %d messages, want one", len(*sent))
	}
}
