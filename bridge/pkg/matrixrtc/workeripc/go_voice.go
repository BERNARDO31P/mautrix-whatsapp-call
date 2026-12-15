//go:build livekit_pinned

package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type voicePublisher interface {
	Ready() bool
	WriteSample([]byte, time.Duration, *uint8) error
}
type voiceSubscriber interface {
	Live() bool
	ReadFrame(context.Context) (sfuroom.ReceivedFrame, error)
}

var _ voicePublisher = (*sfuroom.Publisher)(nil)
var _ voiceSubscriber = (*sfuroom.Subscription)(nil)

// GoVoice joins the existing bridge PCM interface to the opt-in Go
// encrypted room. The call owner must supply its actual post-answer
// generation and replace this adapter whenever the audio source changes.
type GoVoice struct {
	callID       string
	active       func() bool
	audio        *AudioBridge
	tx           voicePublisher
	rx           voiceSubscriber
	expectedPeer mediakey.Binding
}

func NewGoVoice(callID string, bitrate int, active func() bool, tx *sfuroom.Publisher, rx *sfuroom.Subscription, expectedPeer mediakey.Binding) (*GoVoice, error) {
	if tx == nil || rx == nil || callID == "" || active == nil || !active() {
		return nil, ErrAudioScope
	}
	audio, err := NewAudioBridge(bitrate, active)
	if err != nil {
		return nil, err
	}
	return &GoVoice{callID: callID, active: active, audio: audio, tx: tx, rx: rx, expectedPeer: expectedPeer}, nil
}

// PushWhatsAppPCM is called by the bounded audio lane, never by the gateway
// reader's control lane. The protected publisher rechecks packet egress.
func (v *GoVoice) PushWhatsAppPCM(ctx context.Context, message rtcwire.Message) error {
	if v == nil || !v.active() || !v.tx.Ready() {
		return ErrAudioScope
	}
	return v.audio.EncodeWhatsAppAudio(ctx, v.callID, message, func(payload []byte, frameDuration time.Duration) error {
		if !v.active() || !v.tx.Ready() {
			return ErrAudioScope
		}
		return v.tx.WriteSample(payload, frameDuration, nil)
	})
}

// ForwardMatrixPCM reads only authenticated Opus from the selected human
// microphone. A revoked receiver must not race the actual bridge socket send.
func (v *GoVoice) ForwardMatrixPCM(ctx context.Context, destination *rtcwire.Peer) error {
	if v == nil || ctx == nil || destination == nil {
		return ErrAudioScope
	}
	live := func() bool { return v.active() && v.rx.Live() }
	for ctx.Err() == nil && live() {
		f, err := v.rx.ReadFrame(ctx)
		if errors.Is(err, sfuroom.ErrRemoteReadWindow) {
			continue
		}
		if err != nil {
			return err
		}
		if !live() || f.Peer != v.expectedPeer || f.Source != sfuroom.Microphone || f.Codec != mediakey.Opus {
			return ErrAudioScope
		}
		if err = v.audio.SendMatrixAudioIfCurrent(ctx, destination, v.callID, f.Data, f.RTPTimestamp, live); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrAudioScope
}

func (v *GoVoice) Close() {
	if v != nil {
		v.audio.Close()
	}
}
