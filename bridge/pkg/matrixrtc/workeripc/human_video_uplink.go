//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type GoHumanVideo struct {
	call           string
	binary         string
	peer           mediakey.Binding
	group          bool // Enables independently scoped screen/camera generations.
	aggregateGroup bool
	voiceStart     bool
	tier           uint8
	live           func() bool
	manifest       func() (sfuroom.PeerManifest, error)
	runSource      func(context.Context, *rtcwire.Peer, sfuroom.PeerManifest, MatrixVideoSpec, string) error
	keyframe       atomic.Uint64
	sequence       atomic.Uint64
	wireStarted    atomic.Bool
}

func (r *JoinedGoRoom) NewHumanVideo(call, binary string, media AdmittedGoMedia, human mediakey.Binding, flow focus.Flow, group bool, tier uint8) (*GoHumanVideo, error) {
	if call == "" || tier > 2 || !r.Live() || media.Scope == nil || media.Current == nil || !media.Current() ||
		(flow != focus.MSC4195 && flow != focus.LegacyOpenID) || !media.Scope.PeerCurrent(human) {
		return nil, ErrVideoGeneration
	}
	room := r.receiveRoom(flow)
	r.mu.Lock()
	owned := r.scope == media.Scope && media.Scope.IsLocal(media.Local)
	r.mu.Unlock()
	if room == nil || !owned {
		return nil, ErrVideoGeneration
	}
	current := func() bool { return media.Current() && media.Scope.PeerKeyReady(human) }
	return &GoHumanVideo{call: call, binary: binary, peer: human, group: group, tier: tier, live: current,
		manifest: func() (sfuroom.PeerManifest, error) {
			return room.ObservePeerManifest(media.Scope, sfuroom.ManifestRequest{Peer: human, Flow: flow, Current: current})
		}, runSource: func(ctx context.Context, dst *rtcwire.Peer, m sfuroom.PeerManifest, spec MatrixVideoSpec, sid string) (err error) {
			task, stop := context.WithTimeout(ctx, 3*time.Second)
			sub, err := room.SubscribeEncrypted(task, media.Scope, sfuroom.ReceiveRequest{Peer: human, Flow: flow, ParticipantSID: m.ParticipantSID, TrackSID: sid, Source: spec.Source, Current: spec.Current})
			stop()
			if err != nil {
				return err
			}
			defer func() { err = errors.Join(err, sub.Close()) }()
			actor, err := NewGoMatrixVideo(ctx, binary, spec, sub)
			if err != nil {
				return err
			}
			defer actor.Close()
			return actor.Run(dst)
		},
	}, nil
}

// KeyFrame retires the old encoder. A replacement starts on a fresh IDR;
// no queued frame from the old encoder can reach the provider afterwards.
func (v *GoHumanVideo) KeyFrame() {
	if v != nil {
		for {
			n := v.keyframe.Load()
			if n == math.MaxUint64 || v.keyframe.CompareAndSwap(n, n+1) {
				return
			}
		}
	}
}

func selectHumanVideo(m sfuroom.PeerManifest, group bool) sfuroom.AdvertisedTrack {
	var camera sfuroom.AdvertisedTrack
	for _, t := range m.Tracks {
		if t.Muted {
			continue
		}
		if group && t.Source == sfuroom.ScreenShare {
			return t
		}
		if t.Source == sfuroom.Camera {
			camera = t
		}
	}
	return camera
}

func advertisedCamera(m sfuroom.PeerManifest) sfuroom.AdvertisedTrack {
	for _, t := range m.Tracks {
		if t.Source == sfuroom.Camera {
			return t
		}
	}
	return sfuroom.AdvertisedTrack{}
}

func (v *GoHumanVideo) Forward(ctx context.Context, dst *rtcwire.Peer, connected func() bool) error {
	if v == nil || ctx == nil || dst == nil || connected == nil || v.live == nil || v.manifest == nil || v.runSource == nil {
		return ErrVideoGeneration
	}
	live := func() bool { return ctx.Err() == nil && connected() && v.live() }
	var serial uint64
	var wireActive, observedCamera, observedOutboundVideo bool
	var directCamera sfuroom.AdvertisedTrack
	var failures uint8
	var previous struct {
		participant, track string
		revision           uint64
	}
	for live() {
		m, e := v.manifest()
		if e != nil || m.Peer != v.peer {
			return errors.Join(ErrVideoGeneration, e)
		}
		track := selectHumanVideo(m, v.group)
		n := v.keyframe.Load()
		if previous.participant != m.ParticipantSID || previous.track != track.SID || previous.revision != n {
			previous.participant, previous.track, previous.revision = m.ParticipantSID, track.SID, n
			failures = 0
		}
		control := ""
		if !v.group {
			camera := advertisedCamera(m)
			switch {
			case camera.Muted && (!observedCamera || camera != directCamera || wireActive),
				!v.aggregateGroup && !v.voiceStart && !observedCamera && camera.SID == "":
				// Muting preserves negotiated video while no Matrix camera
				// is sending. STOP instead tears down a direct video leg.
				control = "matrix_video_mute"
			case directCamera.SID != "" && camera.SID == "":
				control = "matrix_video_stop"
			}
			if v.voiceStart && !wireActive && !observedOutboundVideo {
				control = ""
			}
			if control != "" {
				stillObserved := func() bool {
					next, e := v.manifest()
					return live() && e == nil && next.Peer == m.Peer && next.Flow == m.Flow &&
						next.ParticipantSID == m.ParticipantSID && advertisedCamera(next) == camera
				}
				deadline, stop := context.WithTimeout(ctx, 300*time.Millisecond)
				sent, e := dst.SendContextIfCurrent(deadline, rtcwire.Message{Type: control, CallID: v.call}, stillObserved)
				stop()
				if e != nil {
					return errors.Join(ErrVideoGeneration, e)
				}
				if !sent {
					continue
				}
				wireActive = false
			}
			observedCamera, directCamera = true, camera
		}
		if wireActive {
			// Wait for the old encoder and subscription to settle before
			// writing the reset. A direct codec retry does not withdraw
			// the advertised camera or tear down negotiated video.
			control := "matrix_video_mute"
			if v.group {
				control = "matrix_video_stop"
			}
			deadline, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			sent, e := dst.SendContextIfCurrent(deadline, rtcwire.Message{Type: control, CallID: v.call, Group: v.group}, live)
			stop()
			if !sent || e != nil {
				return errors.Join(ErrVideoGeneration, e)
			}
			wireActive = false
		}
		if track.SID == "" || failures >= 3 {
			// Audio can continue across an unavailable video source. Retrying
			// this source resumes only with a new publication or explicit PLI.
			if !waitHumanAudio(ctx, 100*time.Millisecond) {
				break
			}
			continue
		}
		if v.group {
			before := v.sequence.Load()
			if before == math.MaxUint64 || !v.sequence.CompareAndSwap(before, before+1) {
				return ErrVideoGeneration
			}
			serial = before + 1
		}
		current := func() bool {
			if !live() || v.keyframe.Load() != n {
				return false
			}
			next, e := v.manifest()
			return e == nil && next.Peer == v.peer && next.Flow == m.Flow && next.ParticipantSID == m.ParticipantSID &&
				selectHumanVideo(next, v.group) == track && live() && v.keyframe.Load() == n
		}
		if !current() {
			continue
		}
		var started atomic.Bool
		_ = v.runSource(ctx, dst, m, MatrixVideoSpec{CallID: v.call, Group: v.group, Generation: serial, Source: track.Source,
			Peer: v.peer, RateTier: v.tier, Current: current, onStart: func() { started.Store(true); v.wireStarted.Store(true) }}, track.SID)
		// A failed codec start in a voice call must not fabricate a camera
		// change if no start control ever crossed the provider boundary.
		wireActive = !v.voiceStart || started.Load()
		observedOutboundVideo = observedOutboundVideo || started.Load()
		if current() {
			failures++
			if !waitHumanAudio(ctx, time.Duration(failures)*100*time.Millisecond) {
				break
			}
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return ErrVideoGeneration
}
