//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

const pairRecoveryBudget = 60 * time.Second

func allowsPairRecovery(req rtcwire.Message, hasAudienceCheck bool) bool {
	if req.Group {
		return false
	}
	if req.Peer == "call-link" {
		return hasAudienceCheck && validCall(req)
	}
	return true
}

func allowsConnectedPairRecovery(c GoConnectedRoomConfig, witness aggregateRecovery) bool {
	if c.Joined == nil || c.GroupOperator != nil || !witness.current(c.Joined.plan.handover) {
		return false
	}
	if c.Request.Group {
		return c.Joined.plan.handover != nil && validCall(c.Request)
	}
	return c.Joined.plan.handover == nil && allowsPairRecovery(c.Request, c.recoveryAudience != nil)
}

// pairRecoveryOwner retains the original call authorization, not a media
// session. Every subsequent physical interruption must prove it anew.
type pairRecoveryOwner struct {
	witness   aggregateRecovery
	authority *pairRecoveryAuthority
}

func (s *GoConnectedRoomCall) pairRecoveryOwner(ctx context.Context, ingress *GatewayIngress) *pairRecoveryOwner {
	c := s.config
	fence := s.room.plan.handover
	witness := fence.pinAggregateRecovery()
	if !allowsConnectedPairRecovery(c, witness) || c.RecoveryCurrent == nil {
		return nil
	}
	// Do not retain past transport/media sessions through this closure.
	admission, closed, stopped := c.RecoveryCurrent, &s.closed, &s.aggregateStopped
	return &pairRecoveryOwner{witness: witness, authority: &pairRecoveryAuthority{current: func() bool {
		return ctx.Err() == nil && ingress.Live() && !closed.Load() && !stopped.Load() &&
			witness.current(fence) && admission()
	}}}
}

func (s *GoConnectedRoomCall) prepareRecoveredPair(ctx context.Context, ingress *GatewayIngress, wire *rtcwire.Peer, owner *pairRecoveryOwner, original error) (*GoConnectedRoomCall, error) {
	c := s.config
	if owner == nil || !owner.authority.current() {
		return nil, original
	}
	current := owner.authority.current
	physicalLost := s.room.hasRecoverablePairTransport(c.HumanFlow)
	var existing *sfuroom.Room
	var reappear peerReappearance
	if !physicalLost {
		existing, reappear = s.peerReappearance(owner)
		if existing == nil {
			return nil, original
		}
		present, presentErr := reappear.observe()
		if !errors.Is(presentErr, sfuroom.ErrPeerAbsent) && !(presentErr == nil && (s.peerInterrupted.Load() || errors.Is(original, sfuroom.ErrPeerAbsent) ||
			c.recoverySID != "" && present.ParticipantSID != c.recoverySID)) {
			return nil, original
		}
	}
	pause, err := ingress.suspendPairMedia()
	if err != nil {
		return nil, errors.Join(original, err)
	}
	task, stop := context.WithTimeout(ctx, pairRecoveryBudget)
	defer stop()
	stopWire := context.AfterFunc(ingress.Context(), stop)
	defer stopWire()

	var previousVideo uint64
	if s.video != nil {
		if s.video.groupSequence == nil || s.video.seedSequence == nil || s.video.wireStarted == nil {
			return nil, ErrConnectedMedia
		}
		previousVideo = s.video.groupSequence()
		if err = s.video.Close(); err != nil {
			return nil, err
		}
		if s.video.wireStarted() {
			// Flush the connector's old outbound video generation without
			// tearing down the negotiated direct video leg.
			control, cancel := context.WithTimeout(task, 300*time.Millisecond)
			sent, sendErr := wire.SendContextIfCurrent(control, rtcwire.Message{Type: "matrix_video_mute", CallID: c.Request.CallID}, current)
			cancel()
			if sendErr != nil || !sent {
				return nil, errors.Join(ErrConnectedMedia, sendErr)
			}
		}
	}
	if err = s.mic.Close(); err != nil {
		return nil, err
	}
	var media AdmittedGoMedia
	var verifiedSID string
	if physicalLost {
		media, err = s.room.recoverPairTransport(task, c.HumanFlow, owner.witness, owner.authority, c.recoveryAudience)
	} else {
		control, cancel := context.WithTimeout(task, 300*time.Millisecond)
		sent, sendErr := wire.SendContextIfCurrent(control, rtcwire.Message{Type: "matrix_audio_mute", CallID: c.Request.CallID}, current)
		cancel()
		if sendErr != nil || !sent {
			return nil, errors.Join(ErrConnectedMedia, sendErr)
		}
		var returning sfuroom.PeerManifest
		returning, err = reappear.wait(task)
		if err == nil {
			verifiedSID = returning.ParticipantSID
			media, err = s.room.recoverPeerSenderEpoch(task, existing, c, owner, func() bool {
				manifest, e := reappear.observe()
				return e == nil && manifest.ParticipantSID == verifiedSID
			})
		}
	}
	if err != nil {
		return nil, errors.Join(original, err)
	}
	c.Media = media
	replacement := s.room.receiveRoom(c.HumanFlow)
	if replacement == nil {
		return nil, ErrConnectedMedia
	}
	flow := c.HumanFlow
	exact := focus.AdmittedLiveKit{Modern: flow == focus.MSC4195, Legacy: flow == focus.LegacyOpenID}
	ownsPeer := func() bool {
		if !current() || !media.Current() {
			return false
		}
		if verifiedSID != "" {
			return replacement.PeerSIDCurrent(media.Scope, sfuroom.ManifestRequest{Peer: c.Human, Flow: flow, Current: media.Current}, verifiedSID)
		}
		f, e := replacement.ResolvePeerFlow(media.Scope, c.Human, exact, media.Current)
		return e == nil && f == flow
	}
	for task.Err() == nil && current() && !ownsPeer() {
		if !waitHumanAudio(task, 30*time.Millisecond) {
			break
		}
	}
	if !ownsPeer() || task.Err() != nil {
		return nil, ErrUnverifiedPickup
	}
	c.Media.Current = ownsPeer
	c.PickupCurrent = ownsPeer
	c.resuming = true
	c.recoverySID = verifiedSID

	// Begin with a muted microphone and no camera while probing. Only
	// control state read from the same authenticated gateway applies on
	// the new media generations, immediately before forwarding.
	c.Initial = EarlyMediaState{AudioMuteKnown: true, AudioMuted: true}
	c.Video = nil
	if s.video != nil {
		c.Video, err = NewGoVideoLanes(task, c.Request, s.room, c.Media, flow, c.Initial, c.FFmpeg, 1, false)
		if err != nil {
			return nil, err
		}
		c.Video.seedSequence(previousVideo)
	}

	resumed, err := PrepareGoConnectedRoom(task, c)
	if err == nil {
		err = activateResumedPair(ctx, task, ingress, pause, &resumed.media, ownsPeer)
	}
	if err != nil {
		if resumed != nil {
			err = errors.Join(err, resumed.closeMedia())
		} else if c.Video != nil {
			err = errors.Join(err, c.Video.Close())
		}
		return nil, err
	}
	return resumed, nil
}
