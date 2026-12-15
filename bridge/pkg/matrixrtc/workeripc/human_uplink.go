//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type humanMicSubscription interface {
	voiceSubscriber
	Close() error
}

type GoHumanMicrophone struct {
	call      string
	bitrate   int
	peer      mediakey.Binding
	current   func() bool
	manifest  func() (sfuroom.PeerManifest, error)
	subscribe func(context.Context, sfuroom.PeerManifest, sfuroom.AdvertisedTrack, func() bool) (humanMicSubscription, error)
}

// NewHumanMicrophone routes only the exact pinned Matrix human, including
// when the provider side represents several independently published ghosts.
func (r *JoinedGoRoom) NewHumanMicrophone(call string, media AdmittedGoMedia, human mediakey.Binding, selectedFlow focus.Flow, bitrate int) (*GoHumanMicrophone, error) {
	if call == "" || !r.Live() || media.Scope == nil || media.Current == nil || !media.Current() || selectedFlow == 0 {
		return nil, ErrConnectedMedia
	}
	room := r.receiveRoom(selectedFlow)
	r.mu.Lock()
	owned := r.scope == media.Scope && media.Scope.IsLocal(media.Local) && media.Scope.PeerCurrent(human)
	r.mu.Unlock()
	if room == nil || !owned {
		return nil, ErrConnectedMedia
	}
	current := func() bool { return media.Current() && media.Scope.PeerKeyReady(human) }
	return &GoHumanMicrophone{call: call, bitrate: bitrate, peer: human, current: current,
		manifest: func() (sfuroom.PeerManifest, error) {
			return room.ObservePeerManifest(media.Scope, sfuroom.ManifestRequest{Peer: human, Flow: selectedFlow, Current: current})
		},
		subscribe: func(ctx context.Context, m sfuroom.PeerManifest, t sfuroom.AdvertisedTrack, guard func() bool) (humanMicSubscription, error) {
			return room.SubscribeEncrypted(ctx, media.Scope, sfuroom.ReceiveRequest{Peer: human, Flow: selectedFlow, ParticipantSID: m.ParticipantSID, TrackSID: t.SID, Source: sfuroom.Microphone, Current: guard})
		},
	}, nil
}

func selectHumanMic(m sfuroom.PeerManifest) sfuroom.AdvertisedTrack {
	for _, t := range m.Tracks {
		if t.Source == sfuroom.Microphone {
			return t
		}
	}
	return sfuroom.AdvertisedTrack{Source: sfuroom.Microphone, Muted: true}
}

func (h *GoHumanMicrophone) Forward(ctx context.Context, dst *rtcwire.Peer, connected func() bool) error {
	if h == nil || ctx == nil || dst == nil || h.current == nil || connected == nil || h.manifest == nil || h.subscribe == nil {
		return ErrConnectedMedia
	}
	live := func() bool { return ctx.Err() == nil && connected() && h.current() }
	var lastState *bool
	var retries int
	var trackSID string
	var ownerSID string
	for live() {
		observation, err := h.manifest()
		if err != nil || observation.Peer != h.peer || !live() {
			return errors.Join(ErrConnectedMedia, err)
		}
		mic := selectHumanMic(observation)
		muted := mic.SID == "" || mic.Muted
		// Do not use a copied SDK snapshot as an egress permit. The exact
		// participant object and advertised track/mute state are read again
		// under the wire send fence. Camera changes do not affect this lane.
		current := func() bool {
			if !live() {
				return false
			}
			next, e := h.manifest()
			return e == nil && next.Peer == h.peer && next.Flow == observation.Flow &&
				next.ParticipantSID == observation.ParticipantSID && selectHumanMic(next) == mic && live()
		}
		if muted {
			if err = h.sendMute(ctx, dst, true, &lastState, current); err != nil && current() {
				return err
			}
			retries = 0
			if !waitHumanAudio(ctx, 80*time.Millisecond) {
				break
			}
			continue
		}
		if ownerSID != observation.ParticipantSID || trackSID != mic.SID {
			ownerSID, trackSID, retries = observation.ParticipantSID, mic.SID, 0
		}
		if retries >= 3 {
			return ErrConnectedMedia
		}
		err = h.forwardSource(ctx, dst, observation, mic, &lastState, current)
		if ctx.Err() != nil || !live() {
			break
		}
		if !current() {
			continue
		}
		if err != nil {
			retries++
			if !waitHumanAudio(ctx, time.Duration(retries)*100*time.Millisecond) {
				break
			}
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return ErrConnectedMedia
}

func (h *GoHumanMicrophone) forwardSource(ctx context.Context, dst *rtcwire.Peer, m sfuroom.PeerManifest, mic sfuroom.AdvertisedTrack, last **bool, current func() bool) (err error) {
	setup, stop := context.WithTimeout(ctx, 3*time.Second)
	sub, err := h.subscribe(setup, m, mic, current)
	stop()
	if err != nil || sub == nil {
		return errors.Join(ErrConnectedMedia, err)
	}
	defer func() { err = errors.Join(err, sub.Close()) }()
	active := func() bool { return current() && sub.Live() }
	codec, err := NewAudioBridge(h.bitrate, active)
	if err != nil {
		return err
	}
	defer codec.Close()
	if err = h.sendMute(ctx, dst, false, last, active); err != nil {
		return err
	}
	for active() {
		f, e := sub.ReadFrame(ctx)
		if errors.Is(e, sfuroom.ErrRemoteReadWindow) {
			continue
		}
		if e != nil {
			return e
		}
		if !active() || f.Peer != h.peer || f.Source != sfuroom.Microphone || f.Codec != mediakey.Opus {
			return ErrConnectedMedia
		}
		e = codec.SendMatrixAudioIfCurrent(ctx, dst, h.call, f.Data, f.RTPTimestamp, active)
		clear(f.Data)
		if e != nil {
			return e
		}
	}
	return ErrConnectedMedia
}

func (h *GoHumanMicrophone) sendMute(ctx context.Context, dst *rtcwire.Peer, muted bool, last **bool, current func() bool) error {
	if *last != nil && **last == muted {
		return nil
	}
	typ := "matrix_audio_unmute"
	if muted {
		typ = "matrix_audio_mute"
	}
	sent, err := dst.SendContextIfCurrent(ctx, rtcwire.Message{Type: typ, CallID: h.call}, current)
	if !sent {
		return errors.Join(ErrConnectedMedia, err)
	}
	*last = &muted
	return nil
}

func waitHumanAudio(ctx context.Context, delay time.Duration) bool {
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
