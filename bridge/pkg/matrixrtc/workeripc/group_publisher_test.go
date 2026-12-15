package workeripc

import (
	"bytes"
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

type micProbe struct {
	spec   ghostAudioSpec
	frames int
	closed bool
}

func (p *micProbe) Close() error { p.closed = true; return nil }
func (p *micProbe) Push(_ context.Context, m rtcwire.Message, guard func() bool) error {
	if p.closed || !p.spec.Current() || !guard() || m.ParticipantSource.SSRC != p.spec.SSRC {
		return ErrGroupPublication
	}
	p.frames++
	return nil
}

type cameraProbe struct {
	spec   ghostVideoSpec
	frames int
	done   chan struct{}
	closed atomic.Bool
}

func (p *cameraProbe) Close() error {
	if p.spec.Current() {
		return ErrGroupPublication
	}
	if p.closed.CompareAndSwap(false, true) {
		close(p.done)
	}
	return nil
}
func (p *cameraProbe) Run(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		return nil
	}
}
func (p *cameraProbe) PushIfCurrent(m rtcwire.Message, guard func() bool) error {
	if p.closed.Load() || !p.spec.Current() || !guard() || m.ParticipantSource.SSRC != p.spec.Source.SSRC ||
		m.ParticipantSource.RoleRevision != p.spec.Source.RoleRevision {
		return ErrGroupPublication
	}
	p.frames++
	return nil
}

type muteProbe struct {
	current func() bool
	closed  bool
}

func (m *muteProbe) Close() error {
	if m.current() {
		return ErrGroupPublication
	}
	m.closed = true
	return nil
}

func TestGoGhostPublisherKeepsExactSourcesAndReplacesMuteAndScreenGenerations(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	a, b := testA, testB
	b.GhostMXID = a.GhostMXID // two devices distinctly approved for one ghost
	var audios []*micProbe
	var videos []*cameraProbe
	var mutes []*muteProbe
	keys := make(chan rtcwire.Message, 4)
	owner, e := newGhostPublisher(ctx, ghostPublisherConfig{CallID: "call-group", Ghost: a.GhostMXID, Generation: testGroupEpoch,
		Sources: []rtcwire.ParticipantBinding{a, b}, Current: func() bool { return true }}, ghostPublisherFactories{
		audio: func(s ghostAudioSpec) (groupMic, error) {
			v := &micProbe{spec: s}
			audios = append(audios, v)
			return v, nil
		},
		video: func(s ghostVideoSpec) (groupCamera, error) {
			v := &cameraProbe{spec: s, done: make(chan struct{})}
			videos = append(videos, v)
			return v, nil
		},
		mute: func(current func() bool) (io.Closer, error) {
			v := &muteProbe{current: current}
			mutes = append(mutes, v)
			return v, nil
		},
		request: func(_ context.Context, m rtcwire.Message, now func() bool) error {
			if !now() || !rtcwire.ValidParticipantKeyframe(m) {
				return ErrGroupPublication
			}
			keys <- m
			return nil
		},
	})
	if e != nil {
		t.Fatal(e)
	}
	defer owner.Close()
	now := time.Now()
	owner.now = func() time.Time { return now }
	active := func() bool { return true }
	dispatch := func(m rtcwire.Message) {
		t.Helper()
		if e := owner.HandleGroupFrame(ctx, m, active); e != nil {
			t.Fatalf("group source failed %q state=%d: %v", m.Type, m.State, e)
		}
	}
	pcm := func(s rtcwire.ParticipantBinding, ssrc uint32, ts uint64) rtcwire.Message {
		v := participantAudioForTest(t, s)
		v.ParticipantSource.SSRC, v.Timestamp = ssrc, ts
		return v
	}
	control := func(s rtcwire.ParticipantBinding, state int, role uint64) {
		m := groupProbe("whatsapp_participant_state", s)
		m.State, m.Timestamp = state, role
		dispatch(m)
	}
	dispatch(pcm(a, 4, 0))
	dispatch(pcm(a, 4, 0)) // duplicate
	dispatch(pcm(b, 7, 5)) // cannot interrupt A's current source hold
	if len(audios) != 1 || audios[0].frames != 1 {
		t.Fatal("microphone mixed device ownership or admitted duplicate PCM")
	}
	now = now.Add(groupAudioHold + time.Millisecond)
	dispatch(pcm(b, 7, 55))
	if len(audios) != 2 || !audios[0].closed || audios[0].spec.Current() || audios[1].spec.Binding.Device != b.Device {
		t.Fatal("replacement microphone inherited former role or output buffer")
	}
	control(b, 1, 0)
	if !audios[1].closed || len(mutes) != 0 {
		t.Fatal("unknown device was counted as explicitly muted")
	}
	control(a, 1, 0)
	if len(mutes) != 1 || mutes[0].closed {
		t.Fatal("all explicitly muted devices did not create a muted publication")
	}
	dispatch(pcm(a, 4, 88))
	if len(audios) != 2 {
		t.Fatal("muted microphone allowed new PCM")
	}
	control(a, 2, 0)
	dispatch(pcm(a, 4, 99))
	if !mutes[0].closed || len(audios) != 3 {
		t.Fatal("unmute reopened the muted track instead of creating a fresh route")
	}

	nal := func(kind byte) []byte { return []byte{0, 0, 0, 1, kind, 0x40} }
	vframe := func(src rtcwire.ParticipantBinding, role uint64, screen bool, ts uint64, data []byte) rtcwire.Message {
		return rtcwire.Message{Type: "whatsapp_participant_video", CallID: "call-group", Group: true, Generation: testGroupEpoch, Timestamp: ts,
			ParticipantSource: &rtcwire.ParticipantSource{ParticipantID: src.ParticipantID, Device: src.Device, SSRC: 79,
				RTPClockRate: 90000, RoleRevision: role, ScreenShare: screen}, Data: data}
	}
	full := bytes.Join([][]byte{nal(0x67), nal(0x68), nal(0x65)}, nil)
	dispatch(vframe(a, 7, true, 100, full))
	if len(videos) != 0 {
		t.Fatal("a media frame inferred its own screen role")
	}
	control(a, 5, 7)
	dispatch(vframe(a, 7, true, 101, bytes.Join([][]byte{nal(0x67), nal(0x68)}, nil)))
	dispatch(vframe(a, 7, true, 102, nal(0x65)))
	if len(videos) != 1 || !videos[0].spec.Source.ScreenShare || videos[0].frames != 1 {
		t.Fatal("current screen IDR could not use exact separately received parameters")
	}
	control(a, 3, 0)
	dispatch(vframe(a, 7, true, 104, nal(0x41)))
	if videos[0].closed.Load() || videos[0].frames != 2 {
		t.Fatal("camera-off stopped a distinct screen share")
	}
	videos[0].spec.Refresh()
	select {
	case k := <-keys:
		if k.ParticipantSource.SSRC != 79 || k.ParticipantSource.ParticipantID != a.ParticipantID {
			t.Fatal("PLI targeted another provider source")
		}
	case <-ctx.Done():
		t.Fatal("current selected video did not request a fresh keyframe")
	}
	dispatch(vframe(a, 7, true, 108, nal(0x41)))
	if !videos[0].closed.Load() || videos[0].frames != 2 {
		t.Fatal("predictive frame entered an invalidated video generation")
	}
	dispatch(vframe(a, 7, true, 109, nal(0x65)))
	if len(videos) != 2 || videos[1].frames != 1 {
		t.Fatal("keyframe did not replace invalidated encoder")
	}
	control(a, 6, 8)
	dispatch(vframe(a, 7, true, 110, full))
	if !videos[1].closed.Load() || len(videos) != 2 {
		t.Fatal("superseded video role remained publishable")
	}
	control(a, 4, 0)
	dispatch(vframe(a, 8, false, 111, full))
	if len(videos) != 3 || videos[2].spec.Source.ScreenShare {
		t.Fatal("camera could not recreate independent track after returning")
	}
	if e = owner.Close(); e != nil || !videos[2].closed.Load() || !audios[2].closed {
		t.Fatalf("group publisher did not close both media before membership release: %v", e)
	}
}
