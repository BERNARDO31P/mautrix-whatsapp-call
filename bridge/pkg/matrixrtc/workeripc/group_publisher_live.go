//go:build linux && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"io"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

// PinnedGroupPublisherConfig is supplied only after the corresponding
// independent ghost has joined the exact Matrix slot and acquired a
// current recipient-scoped LiveKit room and sender-key grant.
type PinnedGroupPublisherConfig struct {
	CallID       string
	Generation   uint64
	Member       mediakey.Binding
	Sources      []rtcwire.ParticipantBinding
	Room         *sfuroom.Room
	Keys         *mediakey.Scope
	FFmpeg       string
	Bitrate      int
	Current      func() bool
	FeedbackPeer *rtcwire.Peer
}

type liveGroupMic struct{ *GoParticipantMicrophone }

func (m liveGroupMic) Push(ctx context.Context, b rtcwire.Message, g func() bool) error {
	e := m.GoParticipantMicrophone.Push(ctx, b, g)
	if errors.Is(e, sfuroom.ErrTrackNotReady) {
		return errGroupTrackNotReady
	}
	return e
}

type liveGroupCamera struct{ *GoWhatsAppVideo }

func (v liveGroupCamera) PushIfCurrent(b rtcwire.Message, g func() bool) error {
	e := v.GoWhatsAppVideo.PushIfCurrent(b, g)
	if errors.Is(e, sfuroom.ErrTrackNotReady) {
		return errGroupTrackNotReady
	}
	return e
}

// NewPinnedGroupPublisher connects ordered independent group routing to
// real scoped Go Opus, FFmpeg and encrypted SFU publication. It neither
// joins a ghost nor authorizes keys, and must not be used without those
// operations and the independent group admission gate.
func NewPinnedGroupPublisher(ctx context.Context, c PinnedGroupPublisherConfig) (GroupPublisher, error) {
	if c.Room == nil || c.Keys == nil || c.Member.User == "" || !c.Keys.IsLocal(c.Member) || c.FFmpeg == "" ||
		c.FeedbackPeer == nil || c.Current == nil || !c.Current() {
		return nil, ErrGroupPublication
	}
	active := func() bool { return c.Room.Usable() && c.Current() }
	f := ghostPublisherFactories{
		audio: func(s ghostAudioSpec) (groupMic, error) {
			p, e := NewGoParticipantMicrophone(ParticipantMicrophoneSpec{
				CallID: s.CallID, Generation: s.Generation, Binding: s.Binding, SSRC: s.SSRC, ProviderClock: s.Clock,
				Bitrate: c.Bitrate, Current: s.Current,
			}, c.Room, c.Keys, c.Member)
			if e != nil {
				return nil, e
			}
			return liveGroupMic{p}, nil
		},
		video: func(s ghostVideoSpec) (groupCamera, error) {
			role := sfuroom.Camera
			if s.Source.ScreenShare {
				role = sfuroom.ScreenShare
			}
			src := s.Source
			src.Discontinuity = false
			p, e := NewGoWhatsAppVideo(ctx, c.FFmpeg, WhatsAppVideoSpec{
				CallID: s.CallID, Generation: s.Generation, Participant: &src, Source: role,
				Orientation: s.Orientation, Current: s.Current,
			}, c.Room, c.Keys, s.Refresh)
			if e != nil {
				return nil, e
			}
			return liveGroupCamera{p}, nil
		},
		mute: func(guard func() bool) (io.Closer, error) {
			p, e := c.Room.PublishEncrypted(c.Keys, sfuroom.PublishOptions{Source: sfuroom.Microphone, Current: guard})
			if e != nil {
				return nil, e
			}
			if e = p.MutePermanently(); e != nil {
				return nil, errors.Join(e, p.Close())
			}
			return p, nil
		},
		request: func(ctx context.Context, m rtcwire.Message, current func() bool) error {
			if !rtcwire.ValidParticipantKeyframe(m) || m.CallID != c.CallID || m.Generation != c.Generation {
				return ErrGroupPublication
			}
			_, e := c.FeedbackPeer.SendContextIfCurrent(ctx, m, current)
			return e
		},
	}
	return newGhostPublisher(ctx, ghostPublisherConfig{c.CallID, c.Member.User, c.Generation, c.Sources, active}, f)
}
