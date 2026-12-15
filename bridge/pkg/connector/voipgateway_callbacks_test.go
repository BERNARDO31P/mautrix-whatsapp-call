package connector

import (
	"context"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestRTCMediaMuteLaneDoesNotWaitForVideoUpgrade(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	audio, video := make(chan rtcMediaCallback, 2), make(chan rtcMediaCallback, 2)
	enqueue := routeRTCMediaCallbacks(ctx, cancel, "call", func(update rtcMediaCallback) error {
		if update.upgrade != 0 {
			close(entered)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
			}
		}
		video <- update
		return nil
	}, func(update rtcMediaCallback) error {
		audio <- update
		return nil
	})
	enqueue(rtcMediaCallback{msg: rtcwire.Message{Type: "whatsapp_video_state", State: 3}, upgrade: 1})
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("video did not enter provider upgrade")
	}
	enqueue(rtcMediaCallback{msg: rtcwire.Message{Type: "whatsapp_video_keyframe"}})
	enqueue(rtcMediaCallback{msg: rtcwire.Message{Type: "whatsapp_audio_mute", Muted: true}})
	enqueue(rtcMediaCallback{msg: rtcwire.Message{Type: "whatsapp_audio_unmute"}})
	check := func(lane <-chan rtcMediaCallback, kind string, muted bool) {
		t.Helper()
		select {
		case u := <-lane:
			if u.msg.Type != kind || u.msg.Muted != muted || u.msg.CallID != "call" {
				t.Fatalf("got %+v, want %s muted=%t for call", u.msg, kind, muted)
			}
		case <-ctx.Done():
			t.Fatalf("%s was blocked", kind)
		}
	}
	check(audio, "whatsapp_audio_mute", true)
	check(audio, "whatsapp_audio_unmute", false)
	select {
	case u := <-video:
		t.Fatalf("unordered video frame %+v", u)
	default:
	}
	close(release)
	check(video, "whatsapp_video_state", false)
	check(video, "whatsapp_video_keyframe", false)
}

func TestDirectCameraCutoverFencesQueuedAndDequeuedPictures(t *testing.T) {
	bus := voipbridge.NewMediaBus(4)
	defer bus.Close()
	gate := &directCameraCutover{}
	gate.attach(bus)
	picture := voipbridge.EncodedVideoFrame{Data: []byte{1}, Generation: 1}
	if !bus.TryDirectVideo(0, picture, nil) || !bus.TryDirectVideo(0, picture, nil) {
		t.Fatal("initial video was not admitted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	detached, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gate.stage(6)
	if bus.VideoFrameCurrent(detached) || bus.TryDirectVideo(0, picture, nil) {
		t.Fatal("pre-stop video survived camera cutover")
	}
	firstResume := gate.stage(1)
	gate.stage(6)
	lastResume := gate.stage(1)
	gate.startWritten(firstResume)
	revision, open := bus.DirectVideoScope()
	if open || revision != lastResume {
		t.Fatal("superseded start reopened the camera")
	}
	gate.startWritten(lastResume)
	if _, open := bus.DirectVideoScope(); !open {
		t.Fatal("current start did not reopen camera")
	}
	bus.TakeVideoResync()
	picture.Generation = 2
	if bus.TryDirectVideo(0, picture, nil) || !bus.TryDirectVideo(lastResume, picture, nil) {
		t.Fatal("resume accepted wrong camera scope")
	}
	next, err := bus.NextVideoFromWhatsApp(ctx)
	if err != nil || next.Generation != 2 {
		t.Fatalf("pre-stop picture remained in queue: %+v %v", next, err)
	}
}

func TestDirectCameraStopBeforeIncomingMediaBus(t *testing.T) {
	gate := &directCameraCutover{}
	gate.stage(6)
	bus := voipbridge.NewMediaBus(1)
	defer bus.Close()
	gate.attach(bus)
	if _, open := bus.DirectVideoScope(); open {
		t.Fatal("camera off during ringing was forgotten when media attached")
	}
}
