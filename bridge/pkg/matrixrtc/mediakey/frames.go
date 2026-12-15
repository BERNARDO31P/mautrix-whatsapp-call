package mediakey

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/livekit/server-sdk-go/v2/e2ee"
	lktypes "github.com/livekit/server-sdk-go/v2/e2ee/types"
)

type Codec string

const (
	Opus Codec = "opus"
	H264 Codec = "h264"
	VP8  Codec = "vp8"
	VP9  Codec = "vp9"
)

const maxFrameBytes = 8 * 1024 * 1024

var ErrMediaFrame = errors.New("invalid MatrixRTC media frame")

func (c Codec) supported() bool {
	return c == Opus || c == H264 || c == VP8 || c == VP9
}

// Encoder and Decoder implement the LiveKit Go sample transform interfaces.
// They do not own RTP transmission, subscription lifetime, or SFU admission.
type Encoder struct {
	scope  *Scope
	codec  Codec
	serial uint64
}
type Decoder struct {
	scope *Scope
	peer  Binding
	codec Codec
	sif   []byte
}

var _ lktypes.FrameEncryptor = (*Encoder)(nil)
var _ lktypes.FrameDecryptor = (*Decoder)(nil)

func (s *Scope) NewEncoder(codec Codec) (*Encoder, error) {
	if !codec.supported() {
		return nil, errors.New("unsupported encrypted MatrixRTC codec")
	}
	return &Encoder{scope: s, codec: codec}, nil
}

// NewEncoder binds the outbound sender to one epoch. Unlike the generic
// adapter, it cannot start selecting the next key on a previous publication.
func (e OutboundEpoch) NewEncoder(codec Codec) (*Encoder, error) {
	if !codec.supported() {
		return nil, ErrMediaFrame
	}
	if !e.Live() {
		return nil, ErrStaleKey
	}
	return &Encoder{scope: e.scope, codec: codec, serial: e.serial}, nil
}

// serverInjectedTrailer must come from the matching authenticated SFU
// connection. A matching server-injected frame is dropped, never forwarded as
// plaintext. Its marker is not media authentication.
func (s *Scope) NewDecoder(peer Binding, codec Codec, serverInjectedTrailer []byte) (*Decoder, error) {
	if !codec.supported() {
		return nil, errors.New("unsupported encrypted MatrixRTC codec")
	}
	if !peer.valid() || !s.matchesRoom(peer) || len(serverInjectedTrailer) > 256 {
		return nil, ErrIneligible
	}
	return &Decoder{s, peer, codec, bytes.Clone(serverInjectedTrailer)}, nil
}

func (e *Encoder) EncryptFrame(frame []byte) ([]byte, error) {
	if len(frame) > maxFrameBytes {
		return nil, ErrMediaFrame
	}
	if len(frame) == 0 {
		return nil, nil
	} // Empty DTX emits no media.
	return e.scope.withOutbound(e.serial, func(index uint8, key [keySize]byte) ([]byte, error) {
		defer clear(key[:])
		if e.codec == H264 {
			result, err := e2ee.EncryptGCMH264Sample(frame, key[:], index)
			// Go's H.264 helper may pass a parameter-only access unit
			// through. The camera assembly layer must pair parameters
			// with a picture before submitting it to this encrypted track.
			if err != nil || len(result) <= len(frame) {
				return nil, ErrMediaFrame
			}
			return result, nil
		}
		return frameGCM(e.codec, frame, key, index, false)
	})
}

func (d *Decoder) DecryptFrame(frame []byte) ([]byte, error) {
	if len(frame) > maxFrameBytes+1024 {
		return nil, ErrMediaFrame
	}
	if len(frame) == 0 {
		return nil, nil
	}
	if len(d.sif) != 0 && bytes.HasSuffix(frame, d.sif) {
		return nil, nil
	}
	if len(frame) < 2 || frame[len(frame)-2] != 12 {
		return nil, ErrMediaFrame
	}
	index := frame[len(frame)-1]
	return d.scope.withInbound(d.peer, index, func(key [keySize]byte) ([]byte, error) {
		defer clear(key[:])
		if d.codec == H264 {
			result, err := e2ee.DecryptGCMH264Sample(frame, key[:], nil)
			if err != nil || len(result) == 0 || len(result) >= len(frame) {
				return nil, ErrMediaFrame
			}
			return result, nil
		}
		return frameGCM(d.codec, frame, key, index, true)
	})
}

func frameGCM(codec Codec, frame []byte, key [keySize]byte, index uint8, decrypt bool) ([]byte, error) {
	defer clear(key[:])
	if len(frame) == 0 {
		return nil, ErrMediaFrame
	}
	var headerLen int
	switch codec {
	case Opus:
		headerLen = 1
	case VP8:
		headerLen = 3
		if frame[0]&1 == 0 {
			headerLen = 10
		}
	case VP9:
		headerLen = 0
	default:
		return nil, ErrMediaFrame
	}
	if len(frame) <= headerLen {
		return nil, ErrMediaFrame
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, ErrMediaFrame
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, ErrMediaFrame
	}
	header := frame[:headerLen]
	out := bytes.Clone(header)
	if decrypt {
		cipherEnd := len(frame) - gcm.NonceSize() - 2
		if cipherEnd <= headerLen+gcm.Overhead() || frame[len(frame)-2] != byte(gcm.NonceSize()) || frame[len(frame)-1] != index {
			return nil, ErrMediaFrame
		}
		opened, err := gcm.Open(out, frame[cipherEnd:len(frame)-2], frame[headerLen:cipherEnd], header)
		if err != nil {
			return nil, ErrMediaFrame
		}
		return opened, nil
	}
	iv := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(iv); err != nil {
		return nil, fmt.Errorf("could not generate a media nonce: %w", err)
	}
	out = gcm.Seal(out, iv, frame[headerLen:], header)
	out = append(out, iv...)
	return append(out, byte(len(iv)), index), nil
}
