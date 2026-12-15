package workeripc

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller/liveopus"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

const (
	bridgeAudioRate     = 16000
	opusRTPClock        = 48000
	matrixFrameSamples  = bridgeAudioRate / 50
	matrixFrameDuration = 20 * time.Millisecond
)

var (
	ErrAudioScope      = errors.New("MatrixRTC audio scope is obsolete")
	ErrOpusUnavailable = errors.New("pinned libopus is unavailable in the MatrixRTC worker")
	ErrAudioBusy       = errors.New("MatrixRTC audio route is busy; drop the stale sample")
)

type pcmEncoder interface {
	Encode([]float32) ([]byte, error)
	Close()
}
type pcmDecoder interface {
	Decode([]byte) ([]float32, error)
	Close()
}

// AudioBridge owns only one negotiated audio route. The same provider libopus
// binding already used by the Go bridge handles 16 kHz mono PCM directly;
// Opus RTP timestamps still use the 48 kHz clock. A replacement audio route
// requires a new adapter rather than reusing decoder tails across participants.
type AudioBridge struct {
	enc         pcmEncoder
	dec         pcmDecoder
	current     func() bool
	spendInput  sync.Mutex
	spendOutput sync.Mutex
	// Source generation, mute and peer retirement can close admission immediately.
	closed            atomic.Bool
	sendingFromWA     atomic.Bool
	sendingFromMatrix atomic.Bool
	once              sync.Once

	used          int
	pending       [rtcwire.AudioSamples]float32
	seenTimestamp bool
	nextTimestamp uint32
}

func NewAudioBridge(bitRate int, current func() bool) (*AudioBridge, error) {
	if !liveopus.Available {
		return nil, ErrOpusUnavailable
	}
	if current == nil || !current() {
		return nil, ErrAudioScope
	}
	enc, err := liveopus.NewEncoder(bitRate)
	if err != nil {
		return nil, err
	}
	dec, err := liveopus.NewDecoder()
	if err != nil {
		enc.Close()
		return nil, err
	}
	return &AudioBridge{enc: enc, dec: dec, current: current}, nil
}

func (a *AudioBridge) Live() bool {
	return a != nil && !a.closed.Load() && a.current != nil && a.current()
}

// EncodeWhatsAppAudio validates one wire PCM frame and emits the normal 20 ms
// Opus samples expected by the Matrix media publisher. Each callback must use
// its own egress check; callbacks are never invoked under the codec lock.
func (a *AudioBridge) EncodeWhatsAppAudio(ctx context.Context, callID string, m rtcwire.Message, emit func([]byte, time.Duration) error) error {
	if ctx == nil || ctx.Err() != nil || !a.Live() || emit == nil {
		return ErrAudioScope
	}
	if callID == "" || m.CallID != callID || m.Type != "whatsapp_audio" {
		return rtcwire.ErrBadAudio
	}
	if !a.sendingFromWA.CompareAndSwap(false, true) {
		return ErrAudioBusy
	}
	defer a.sendingFromWA.Store(false)
	var pcm [rtcwire.AudioSamples]float32
	if err := rtcwire.DecodePCMInto(pcm[:], m.Data); err != nil {
		return err
	}
	defer clear(pcm[:])
	packets, err := a.packetize(ctx, &pcm)
	if err != nil {
		return err
	}
	for _, packet := range packets {
		if ctx.Err() != nil || !a.Live() {
			return ErrAudioScope
		}
		if err = emit(packet, matrixFrameDuration); err != nil {
			return err
		}
	}
	return nil
}

func (a *AudioBridge) packetize(ctx context.Context, pcm *[rtcwire.AudioSamples]float32) ([rtcwire.AudioSamples / matrixFrameSamples][]byte, error) {
	a.spendInput.Lock()
	defer a.spendInput.Unlock()
	var packets [rtcwire.AudioSamples / matrixFrameSamples][]byte
	if ctx.Err() != nil || !a.Live() {
		return packets, ErrAudioScope
	}
	for i := range packets {
		packet, err := a.enc.Encode(pcm[i*matrixFrameSamples : (i+1)*matrixFrameSamples])
		if err != nil {
			return packets, err
		}
		packets[i] = packet
	}
	return packets, nil
}

func (a *AudioBridge) clearReceive() {
	clear(a.pending[:])
	a.used = 0
	a.seenTimestamp = false
	a.nextTimestamp = 0
}

// DecodeMatrixAudio returns whole rtcwire PCM frames only. Timestamp gaps
// discard partial buffered PCM rather than relabeling old audio as current.
// The publisher's tracked receiver verifies source and crypto first.
func (a *AudioBridge) DecodeMatrixAudio(packet []byte, timestamp uint32) ([][]byte, error) {
	if !a.Live() {
		return nil, ErrAudioScope
	}
	a.spendOutput.Lock()
	defer a.spendOutput.Unlock()
	if !a.Live() {
		return nil, ErrAudioScope
	}
	if a.seenTimestamp && int32(timestamp-a.nextTimestamp) < 0 {
		// A duplicate or reordered late packet cannot invalidate current audio.
		return nil, nil
	}
	if a.seenTimestamp && timestamp != a.nextTimestamp {
		a.clearReceive()
	}
	pcm, err := a.dec.Decode(packet)
	if err != nil {
		a.clearReceive()
		return nil, err
	}
	defer clear(pcm)
	if len(pcm) == 0 || len(pcm) > liveopus.MaxDecodeSamples {
		a.clearReceive()
		return nil, rtcwire.ErrBadAudio
	}
	for i, sample := range pcm {
		if math.IsNaN(float64(sample)) || math.IsInf(float64(sample), 0) {
			a.clearReceive()
			return nil, rtcwire.ErrBadAudio
		}
		// libopus can overshoot the float unit interval; the bridge wire cannot.
		pcm[i] = min(1, max(-1, sample))
	}
	a.seenTimestamp = true
	a.nextTimestamp = timestamp + uint32(len(pcm)*(opusRTPClock/bridgeAudioRate))
	var output [][]byte
	for len(pcm) > 0 {
		n := copy(a.pending[a.used:], pcm)
		a.used += n
		pcm = pcm[n:]
		if a.used == len(a.pending) {
			wire, err := rtcwire.EncodePCM(a.pending[:])
			if err != nil {
				a.clearReceive()
				return nil, err
			}
			output = append(output, wire)
			clear(a.pending[:])
			a.used = 0
		}
	}
	if !a.Live() {
		a.clearReceive()
		return nil, ErrAudioScope
	}
	return output, nil
}

func (a *AudioBridge) SendMatrixAudio(ctx context.Context, peer *rtcwire.Peer, callID string, encoded []byte, timestamp uint32) error {
	return a.SendMatrixAudioIfCurrent(ctx, peer, callID, encoded, timestamp, nil)
}

func (a *AudioBridge) SendMatrixAudioIfCurrent(ctx context.Context, peer *rtcwire.Peer, callID string, encoded []byte, timestamp uint32, current func() bool) error {
	allowed := func() bool { return a.Live() && (current == nil || current()) }
	if !allowed() || ctx == nil || ctx.Err() != nil || callID == "" || peer == nil {
		return ErrAudioScope
	}
	if !a.sendingFromMatrix.CompareAndSwap(false, true) {
		return ErrAudioBusy
	}
	defer a.sendingFromMatrix.Store(false)
	frames, err := a.DecodeMatrixAudio(encoded, timestamp)
	if err != nil {
		return err
	}
	for _, frame := range frames {
		ok, err := peer.SendContextIfCurrent(ctx, rtcwire.Message{CallID: callID, Type: "matrix_audio", Data: frame}, allowed)
		if err != nil {
			return err
		}
		if !ok {
			return ErrAudioScope
		}
	}
	return nil
}

func (a *AudioBridge) Close() {
	if a == nil {
		return
	}
	a.closed.Store(true)
	a.once.Do(func() {
		a.spendInput.Lock()
		if a.enc != nil {
			a.enc.Close()
		}
		a.spendInput.Unlock()
		a.spendOutput.Lock()
		if a.dec != nil {
			a.dec.Close()
		}
		a.clearReceive()
		a.spendOutput.Unlock()
	})
}
