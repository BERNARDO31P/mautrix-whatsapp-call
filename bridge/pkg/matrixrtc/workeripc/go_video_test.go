//go:build livekit_pinned && linux

package workeripc

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/video"
)

type cameraPublisherFixture struct {
	frames chan video.Frame
	active atomic.Bool
}

func (p *cameraPublisherFixture) Ready() bool  { return p.active.Load() }
func (p *cameraPublisherFixture) Close() error { p.active.Store(false); return nil }
func (p *cameraPublisherFixture) WriteTimedVideo(b []byte, pts uint64, live func() bool) error {
	if !p.active.Load() || !live() {
		return ErrVideoGeneration
	}
	p.frames <- video.Frame{Data: bytes.Clone(b), Ticks: pts}
	return nil
}

type cameraSubscriberFixture struct {
	frames   chan sfuroom.ReceivedFrame
	requests atomic.Int32
	active   atomic.Bool
}

func (s *cameraSubscriberFixture) Live() bool { return s.active.Load() }
func (s *cameraSubscriberFixture) RequestKeyFrame() error {
	if !s.Live() {
		return ErrVideoGeneration
	}
	s.requests.Add(1)
	return nil
}
func (s *cameraSubscriberFixture) ReadFrame(ctx context.Context) (sfuroom.ReceivedFrame, error) {
	select {
	case f := <-s.frames:
		return f, nil
	case <-ctx.Done():
		return sfuroom.ReceivedFrame{}, ctx.Err()
	}
}

func encodedCameraFixture(t *testing.T) (string, [][]byte) {
	t.Helper()
	bin, err := exec.LookPath("ffmpeg")
	if err != nil {
		if os.Getenv("MATRIXRTC_REQUIRE_FFMPEG") == "1" {
			t.Fatal(err)
		}
		t.Skip("requires native FFmpeg")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	body, err := exec.CommandContext(ctx, bin, "-v", "error", "-nostdin", "-f", "lavfi", "-i", "testsrc2=size=176x120:rate=30", "-frames:v", "5",
		"-threads", "1", "-c:v", "libx264", "-profile:v", "baseline", "-preset", "ultrafast", "-tune", "zerolatency",
		"-x264-params", "aud=1:bframes=0:repeat-headers=1", "-f", "h264", "pipe:1").Output()
	if err != nil {
		t.Fatal(err)
	}
	var starts []int
	for i := 0; i+4 < len(body); {
		n := 0
		if bytes.Equal(body[i:i+4], []byte{0, 0, 0, 1}) {
			n = 4
		} else if bytes.Equal(body[i:i+3], []byte{0, 0, 1}) {
			n = 3
		}
		if n == 0 {
			i++
			continue
		}
		if body[i+n]&31 == 9 {
			starts = append(starts, i)
		}
		i += n
	}
	if len(starts) != 5 || starts[0] != 0 {
		t.Fatalf("unexpected number of FFmpeg access units: %d", len(starts))
	}
	starts = append(starts, len(body))
	out := make([][]byte, 5)
	for i := range out {
		out[i] = body[starts[i]:starts[i+1]]
	}
	if !video.CanStart(video.H264, out[0]) || video.CanStart(video.H264, out[1]) {
		t.Fatal("fixture did not create a predictive GOP")
	}
	return bin, out
}

func TestGoGroupWhatsAppVideoPublishesOnlyTheAcceptedParticipantAndRole(t *testing.T) {
	for pass := 0; pass < 3; pass++ {
		e := exerciseGoGroupWhatsAppVideo(t)
		if e == nil {
			return
		}
		if !errors.Is(e, video.ErrFrameDeadline) {
			t.Fatal(e)
		}
		t.Logf("Native codec probe exceeded the live frame budget on attempt %d; no stale picture was published.", pass+1)
	}
	t.Fatal("the native codec could not produce a single current initial picture")
}

func exerciseGoGroupWhatsAppVideo(t *testing.T) error {
	t.Helper()
	bin, frames := encodedCameraFixture(t)
	p := &cameraPublisherFixture{frames: make(chan video.Frame, 8)}
	p.active.Store(true)
	active := atomic.Bool{}
	active.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	life, retire := context.WithCancel(ctx)
	src := rtcwire.ParticipantSource{ParticipantID: "participant", Device: "device", SSRC: 11, RTPClockRate: 90000, ScreenShare: true, RoleRevision: 27}
	gen := uint64(8)<<32 | 5
	spec := WhatsAppVideoSpec{CallID: "call", Generation: gen, Source: sfuroom.ScreenShare, Orientation: 1, Participant: &src, Current: active.Load}
	v, err := newGoWhatsAppVideo(life, retire, bin, spec, p)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	message := func(source rtcwire.ParticipantSource, i int) rtcwire.Message {
		return rtcwire.Message{Type: "whatsapp_participant_video", CallID: "call", Group: true,
			Generation: gen, Orientation: 1, Timestamp: uint64(i * 3000), ParticipantSource: &source, Data: frames[i]}
	}
	other := src
	other.RoleRevision--
	if err = v.Push(message(other, 0)); !errors.Is(err, ErrVideoGeneration) {
		t.Fatal("different role authored accepted frames")
	}
	other = src
	other.SSRC++
	if err = v.Push(message(other, 0)); !errors.Is(err, ErrVideoGeneration) {
		t.Fatal("different RTP source authored accepted frames")
	}
	if err = v.Push(message(src, 1)); !errors.Is(err, ErrAwaitVideoKeyFrame) {
		t.Fatal("new source admitted non-IDR first")
	}
	saved := src
	src.ParticipantID = "mutated by caller"
	if err = v.Push(message(src, 0)); !errors.Is(err, ErrVideoGeneration) {
		t.Fatal("accepted source snapshot changed after construction")
	}
	done := make(chan error, 1)
	go func() { done <- v.Run(ctx) }()
	for i := range frames {
		if err = v.Push(message(saved, i)); err != nil {
			if errors.Is(err, video.ErrFrameDeadline) {
				return err
			}
			t.Fatalf("push frame %d: %v", i, err)
		}
	}
	select {
	case f := <-p.frames:
		if f.Ticks != 0 || !video.CanStart(video.H264, f.Data) {
			t.Fatal("published output is not an initial independent frame")
		}
	case err := <-done:
		if errors.Is(err, video.ErrFrameDeadline) {
			return err
		}
		t.Fatalf("publication stopped early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	saved.Discontinuity = true
	if err = v.Push(message(saved, 4)); !errors.Is(err, video.ErrDiscontinuity) {
		t.Fatal("matching source discontinuity did not retire encoder")
	}
	if err = v.Push(message(saved, 0)); !errors.Is(err, ErrVideoGeneration) {
		t.Fatal("retired source still offered media")
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("retired codec did not release its writer")
	}
	return nil
}

func TestGoMatrixVideoPreservesGroupScreenControlOrientationAndWireFences(t *testing.T) {
	bin, frames := encodedCameraFixture(t)
	peer := mediakey.Binding{User: "@matrix:example.invalid", Member: "checked", JoinEpoch: 4}
	sub := &cameraSubscriberFixture{frames: make(chan sfuroom.ReceivedFrame, 8)}
	sub.active.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	const gen = 13
	v, err := newGoMatrixVideo(ctx, bin, MatrixVideoSpec{CallID: "call", Group: true, Generation: gen, Source: sfuroom.ScreenShare, Peer: peer, Current: sub.active.Load}, sub)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	done := make(chan error, 1)
	go func() { done <- v.Run(rtcwire.NewPeer(left, left)) }()
	_ = right.SetReadDeadline(time.Now().Add(3 * time.Second))
	sample := func(i int, ts uint32, orientation uint8) sfuroom.ReceivedFrame {
		return sfuroom.ReceivedFrame{Source: sfuroom.ScreenShare, Peer: peer, Codec: mediakey.H264, RTPTimestamp: ts, Orientation: orientation, Data: frames[i]}
	}
	sub.frames <- sample(1, 48000, 0) // triggers one bounded remote request
	for i := range frames {
		sub.frames <- sample(i, uint32(50000+i*3000), 2)
	}
	ctrl, e := rtcwire.Read(right)
	if e != nil || ctrl.Type != "matrix_video_screen_start" || !ctrl.Group || ctrl.CallID != "call" || ctrl.Generation != gen {
		t.Fatalf("expected exact screen start: %+v, %v", ctrl, e)
	}
	frame, e := rtcwire.Read(right)
	if e != nil || frame.Type != "matrix_video" || frame.CallID != "call" || frame.Generation != gen ||
		frame.Orientation != 2 || frame.DurationUS != 33333 || !video.CanStart(video.H264, frame.Data) {
		t.Fatalf("incorrect video envelope: type=%q gen=%d orientation=%d duration=%d err=%v", frame.Type, frame.Generation, frame.Orientation, frame.DurationUS, e)
	}
	if sub.requests.Load() != 1 {
		t.Fatal("initial non-IDR did not request exact selected track refresh")
	}
	v.RequestFreshEncoder()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("retired camera encoder remained active")
	}
	_ = right.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	if _, e = rtcwire.Read(right); e == nil {
		t.Fatal("retired source sent pending video")
	}
}

func TestGoGroupVideoCarriesSourceGuardThroughQueuedNativePicture(t *testing.T) {
	bin, frames := encodedCameraFixture(t)
	p := &cameraPublisherFixture{frames: make(chan video.Frame, 8)}
	p.active.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	life, retire := context.WithCancel(ctx)
	spec := WhatsAppVideoSpec{CallID: "call", Generation: 1, Source: sfuroom.Camera, Current: func() bool { return true }}
	v, e := newGoWhatsAppVideo(life, retire, bin, spec, p)
	if e != nil {
		t.Fatal(e)
	}
	defer v.Close()
	var guard atomic.Bool
	guard.Store(true)
	for i, f := range frames {
		if e = v.PushIfCurrent(rtcwire.Message{Type: "whatsapp_video", CallID: "call", Generation: 1,
			Timestamp: uint64(i * 3000), Data: f}, guard.Load); e != nil {
			t.Fatal(e)
		}
	}
	guard.Store(false)
	e = v.Run(ctx)
	if e == nil || len(p.frames) != 0 {
		t.Fatal("codec output borrowed authorization after the IPC source guard expired")
	}
}
