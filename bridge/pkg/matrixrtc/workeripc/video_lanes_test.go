//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type videoRouteFixture struct {
	spec   WhatsAppVideoSpec
	closed chan struct{}
	once   sync.Once
	pushes int
}

func (v *videoRouteFixture) PushIfCurrent(_ rtcwire.Message, current func() bool) error {
	if !current() || !v.spec.Current() {
		return ErrVideoGeneration
	}
	v.pushes++
	return nil
}
func (v *videoRouteFixture) Run(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-v.closed:
		return nil
	}
}
func (v *videoRouteFixture) Close() error { v.once.Do(func() { close(v.closed) }); return nil }

func TestProviderVideoKeepsDirectStopStickyAndGroupCanResumeFreshGeneration(t *testing.T) {
	for _, group := range []bool{false, true} {
		var tracks []*videoRouteFixture
		c := goProviderCamera{call: "call", group: group, request: make(chan struct{}, 1), current: func() bool { return true },
			install: func(_ context.Context, s WhatsAppVideoSpec, _ func()) (providerVideoRoute, error) {
				v := &videoRouteFixture{spec: s, closed: make(chan struct{})}
				tracks = append(tracks, v)
				return v, nil
			}}
		ctx, stop := context.WithTimeout(context.Background(), time.Second)
		control := func(state int) {
			t.Helper()
			if e := c.Push(ctx, rtcwire.Message{CallID: "call", Type: "whatsapp_video_state", State: state}, func() bool { return true }); e != nil {
				t.Fatal(e)
			}
		}
		frame := func(gen uint64) {
			t.Helper()
			m := connectedProviderFixture("whatsapp_video")
			m.Generation = gen
			if e := c.Push(ctx, m, func() bool { return true }); e != nil {
				t.Fatal(e)
			}
		}
		frame(1)
		control(6)
		frame(1)
		frame(2)
		if len(tracks) != 1 && !group || len(tracks) != 2 && group {
			t.Fatalf("group=%v got %d tracks", group, len(tracks))
		}
		if !group {
			control(1)
			frame(1)
			frame(2)
		}
		if len(tracks) != 2 || tracks[1].spec.Generation != 2 || tracks[1].pushes != 1 {
			t.Fatal("old frame obtained replacement camera")
		}
		if e := c.Gap(ctx, func() bool { return true }); e != nil {
			t.Fatal(e)
		}
		frame(2)
		if len(tracks) != 3 {
			t.Fatal("recovery did not create same-source new codec")
		}
		_ = c.Close()
		stop()
	}
}

func TestHumanVideoFencesCameraBeforeGroupScreenAndUsesFreshGenerationForPLI(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	_ = right.SetDeadline(time.Now().Add(3 * time.Second))
	owner := mediakey.Binding{User: "@human:example.org", Device: "H", Member: "member", JoinEpoch: 3}
	var screen atomic.Bool
	active := make(chan MatrixVideoSpec, 3)
	v := &GoHumanVideo{call: "call", group: true, peer: owner, live: func() bool { return true }, manifest: func() (sfuroom.PeerManifest, error) {
		m := sfuroom.PeerManifest{Peer: owner, Flow: focus.MSC4195, ParticipantSID: "participant",
			Tracks: []sfuroom.AdvertisedTrack{{Source: sfuroom.Camera, SID: "camera"}}}
		if screen.Load() {
			m.Tracks = append(m.Tracks, sfuroom.AdvertisedTrack{Source: sfuroom.ScreenShare, SID: "screen"})
		}
		return m, nil
	}, runSource: func(ctx context.Context, dst *rtcwire.Peer, _ sfuroom.PeerManifest, s MatrixVideoSpec, _ string) error {
		kind := "matrix_video_start"
		if s.Source == sfuroom.ScreenShare {
			kind = "matrix_video_screen_start"
		}
		if _, e := dst.SendContextIfCurrent(ctx, rtcwire.Message{CallID: s.CallID, Type: kind, Group: s.Group, Generation: s.Generation}, s.Current); e != nil {
			return e
		}
		active <- s
		for ctx.Err() == nil && s.Current() {
			waitHumanAudio(ctx, time.Millisecond)
		}
		return nil
	}}
	done := make(chan error, 1)
	go func() { done <- v.Forward(ctx, rtcwire.NewPeer(left, left), func() bool { return true }) }()
	read := func(kind string, gen uint64) {
		t.Helper()
		m, e := rtcwire.Read(right)
		if e != nil || m.Type != kind || m.Generation != gen {
			t.Fatal(m.Type, m.Generation, e)
		}
	}
	read("matrix_video_start", 1)
	first := <-active
	screen.Store(true)
	if first.Current() {
		t.Fatal("old camera route accepted while authenticated screen is selected")
	}
	read("matrix_video_stop", 0)
	read("matrix_video_screen_start", 2)
	second := <-active
	v.KeyFrame()
	if second.Current() {
		t.Fatal("PLI left old encoded frames live")
	}
	read("matrix_video_stop", 0)
	read("matrix_video_screen_start", 3)
	stop()
	<-done
}

func TestGoDirectVideoMutesWithoutStoppingNegotiatedCameraUntilWithdrawal(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 4*time.Second)
	defer stop()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	_ = right.SetDeadline(time.Now().Add(4 * time.Second))
	owner := mediakey.Binding{User: "@human:example.org", Device: "H", Member: "member", JoinEpoch: 3}
	var camera atomic.Int32 // 0 = absent, 1 = active, 2 = muted
	active := make(chan MatrixVideoSpec, 3)
	v := &GoHumanVideo{call: "call", peer: owner, live: func() bool { return true }, manifest: func() (sfuroom.PeerManifest, error) {
		m := sfuroom.PeerManifest{Peer: owner, Flow: focus.MSC4195, ParticipantSID: "participant"}
		if state := camera.Load(); state != 0 {
			m.Tracks = []sfuroom.AdvertisedTrack{{SID: "cam", Source: sfuroom.Camera, Muted: state == 2}}
		}
		return m, nil
	}, runSource: func(ctx context.Context, dst *rtcwire.Peer, _ sfuroom.PeerManifest, s MatrixVideoSpec, _ string) error {
		if _, e := dst.SendContextIfCurrent(ctx, rtcwire.Message{CallID: s.CallID, Type: "matrix_video_start"}, s.Current); e != nil {
			return e
		}
		active <- s
		for ctx.Err() == nil && s.Current() {
			waitHumanAudio(ctx, time.Millisecond)
		}
		return nil
	}}
	done := make(chan error, 1)
	go func() { done <- v.Forward(ctx, rtcwire.NewPeer(left, left), func() bool { return true }) }()
	read := func(kind string) {
		t.Helper()
		m, e := rtcwire.Read(right)
		if e != nil || m.Type != kind || m.Group || m.Generation != 0 {
			t.Fatal(m.Type, m.Generation, e)
		}
	}
	read("matrix_video_mute")
	camera.Store(1)
	read("matrix_video_start")
	first := <-active
	camera.Store(2)
	if first.Current() {
		t.Fatal("muted camera did not fence its encoder")
	}
	read("matrix_video_mute")
	camera.Store(1)
	read("matrix_video_start")
	second := <-active
	v.KeyFrame()
	if second.Current() {
		t.Fatal("PLI did not fence the direct encoder")
	}
	read("matrix_video_mute")
	read("matrix_video_start")
	third := <-active
	camera.Store(0)
	if third.Current() {
		t.Fatal("withdrawn camera did not fence its encoder")
	}
	read("matrix_video_stop")
	stop()
	<-done
}

func TestVoiceCallVideoRequiresProviderConfirmationOnConnectedWire(t *testing.T) {
	ctx, ingress, peer, connector := pipeConnected(t, "call")
	published := make(chan WhatsAppVideoSpec, 3)
	processed := make(chan string, 8)
	camera := newGoProviderCamera(rtcwire.Message{CallID: "call", Type: "incoming"}, func() bool { return true },
		func(_ context.Context, spec WhatsAppVideoSpec, _ func()) (providerVideoRoute, error) {
			published <- spec
			return &videoRouteFixture{spec: spec, closed: make(chan struct{})}, nil
		})
	defer camera.Close()
	c := connectedFixtureConfig("call")
	c.video = func(ctx context.Context, m rtcwire.Message, ok func() bool) error {
		err := camera.Push(ctx, m, ok)
		processed <- m.Type
		return err
	}
	c.videoGap = camera.Gap
	done := make(chan error, 1)
	go func() { done <- c.run(ctx, ingress, peer) }()
	if m, err := rtcwire.Read(connector); err != nil || m.Type != "answer" {
		t.Fatal(m, err)
	}
	write := func(m rtcwire.Message) {
		t.Helper()
		if e := rtcwire.Write(connector, m); e != nil {
			t.Fatal(e)
		}
		select {
		case kind := <-processed:
			if kind != m.Type {
				t.Fatal("control processed out of order", kind)
			}
		case <-ctx.Done():
			t.Fatal("worker did not process", m.Type, ctx.Err())
		}
	}
	state := func(n int) { write(rtcwire.Message{CallID: "call", Type: "whatsapp_video_state", State: n}) }
	frame := connectedProviderFixture("whatsapp_video")
	frame.Generation = 1
	state(3) // proposal is not an accepted upgrade
	write(frame)
	select {
	case <-published:
		t.Fatal("provider opened an unapproved video upgrade")
	default:
	}
	state(1)
	write(frame)
	select {
	case first := <-published:
		if first.Generation != 1 || !first.Current() {
			t.Fatal("approved camera did not publish from the current generation")
		}
		state(6)
		if first.Current() {
			t.Fatal("withdrawal did not fence the old camera")
		}
	case <-ctx.Done():
		t.Fatal("confirmed video did not publish")
	}
	state(1)
	write(frame)
	select {
	case <-published:
		t.Fatal("retired generation revived after another confirmation")
	default:
	}
	frame.Generation = 2
	write(frame)
	select {
	case second := <-published:
		if second.Generation != 2 {
			t.Fatal("replacement selected the wrong camera generation")
		}
	case <-ctx.Done():
		t.Fatal("fresh video generation did not publish")
	}
	if e := rtcwire.Write(connector, rtcwire.Message{CallID: "call", Type: "ended"}); e != nil {
		t.Fatal(e)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("worker did not stop", ctx.Err())
	}
}

func TestOnlyRealDirectVoiceCallsGetStandbyVideo(t *testing.T) {
	for _, row := range []struct {
		peer               string
		group, video, want bool
	}{
		{"123@s.whatsapp.net", false, false, true},
		{"12345@g.us", true, false, false},
		{"call-link", false, false, false},
		{"123@s.whatsapp.net", false, true, true},
		{"12345@g.us", true, true, true},
		{"call-link", false, true, true},
	} {
		msg := rtcwire.Message{Peer: row.peer, Group: row.group, Video: row.video}
		if got := hasGoVideoLanes(msg); got != row.want {
			t.Errorf("peer=%q group=%t video=%t got %t, want %t", row.peer, row.group, row.video, got, row.want)
		}
	}
}

func TestVoiceUplinkDoesNotSignalCameraBeforeAStartCrossesWire(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	owner := mediakey.Binding{User: "@human:example.org", Device: "H", Member: "member", JoinEpoch: 3}
	attempt := make(chan struct{}, 1)
	var ready atomic.Bool
	v := &GoHumanVideo{call: "call", peer: owner, voiceStart: true,
		live: func() bool { return true }, manifest: func() (sfuroom.PeerManifest, error) {
			return sfuroom.PeerManifest{Peer: owner, Flow: focus.MSC4195, ParticipantSID: "participant",
				Tracks: []sfuroom.AdvertisedTrack{{Source: sfuroom.Camera, SID: "camera"}}}, nil
		}, runSource: func(ctx context.Context, dst *rtcwire.Peer, _ sfuroom.PeerManifest, spec MatrixVideoSpec, _ string) error {
			if !ready.Load() {
				select {
				case attempt <- struct{}{}:
				default:
				}
				return ErrVideoGeneration
			}
			sent, e := dst.SendContextIfCurrent(ctx, rtcwire.Message{Type: "matrix_video_start", CallID: "call"}, spec.Current)
			if e != nil || !sent {
				return ErrVideoGeneration
			}
			spec.onStart()
			<-ctx.Done()
			return ctx.Err()
		}}
	done := make(chan error, 1)
	go func() { done <- v.Forward(ctx, rtcwire.NewPeer(left, left), func() bool { return true }) }()
	select {
	case <-attempt:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_ = right.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if got, e := rtcwire.Read(right); e == nil || got.Type != "" {
		t.Fatal("failed initial video sent phantom camera control", got.Type, e)
	}
	ready.Store(true)
	v.KeyFrame()
	_ = right.SetReadDeadline(time.Now().Add(time.Second))
	if m, e := rtcwire.Read(right); e != nil || m.Type != "matrix_video_start" {
		t.Fatal("verified camera did not start later", m.Type, e)
	}
	stop()
	<-done
}
