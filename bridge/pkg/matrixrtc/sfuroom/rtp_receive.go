//go:build livekit_pinned

package sfuroom

import (
	"bytes"
	"errors"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
)

var ErrRTPAssembly = errors.New("invalid or discontinuous MatrixRTC RTP frame")

const (
	maxVideoPackets  = 2048
	maxFragmentBytes = 64 * 1024
	maxReceivedFrame = 8 * 1024 * 1024
)

type encryptedFrame struct {
	timestamp      uint32
	payload        []byte
	discontinuity  bool
	orientation    uint8
	hasOrientation bool
}

// frameAssembler bounds work and retained ciphertext to one selected SSRC.
// The returned bytes are still encrypted; assembly and RTP marker bits do
// not authorize playback. Rearranged fragments of one timestamp can fill a
// gap before the next frame; a timestamp advance never joins two frames.
type frameAssembler struct {
	codec                               mediakey.Codec
	ssrc                                uint32
	active, finished, marker            bool
	timestamp                           uint32
	first, last, end                    uint16
	size                                int
	parts                               map[uint16][]byte
	opusSeen                            bool
	opusSequence                        uint16
	deliveredCurrent, deliveredAny, gap bool
	lastDelivered                       uint16
	orientationID, markerOrientation    uint8
	markerHasOrientation                bool
}

func newFrameAssembler(codec mediakey.Codec, ssrc uint32) (*frameAssembler, error) {
	switch codec {
	case mediakey.Opus, mediakey.H264, mediakey.VP8, mediakey.VP9:
	default:
		return nil, ErrRTPAssembly
	}
	if ssrc == 0 {
		return nil, ErrRTPAssembly
	}
	return &frameAssembler{codec: codec, ssrc: ssrc}, nil
}

func (a *frameAssembler) discard() {
	a.finished = true
	a.parts = nil
	a.size = 0
}

func (a *frameAssembler) Push(packet *rtp.Packet) (*encryptedFrame, error) {
	if packet == nil || packet.SSRC != a.ssrc || packet.Version != 2 || len(packet.Payload) > maxFragmentBytes {
		return nil, ErrRTPAssembly
	}
	if len(packet.Payload) == 0 {
		if a.codec != mediakey.Opus && packet.Padding && a.deliveredCurrent && packet.SequenceNumber == a.lastDelivered+1 {
			a.lastDelivered = packet.SequenceNumber
		}
		return nil, nil
	}
	if a.codec == mediakey.Opus {
		if a.opusSeen && int16(packet.SequenceNumber-a.opusSequence) <= 0 {
			return nil, nil
		}
		a.opusSeen, a.opusSequence = true, packet.SequenceNumber
		return &encryptedFrame{timestamp: packet.Timestamp, payload: bytes.Clone(packet.Payload)}, nil
	}
	if a.active && int32(packet.Timestamp-a.timestamp) < 0 {
		return nil, nil
	}
	if !a.active || packet.Timestamp != a.timestamp {
		a.gap = a.gap || a.active && !a.deliveredCurrent
		a.deliveredCurrent = false
		a.markerHasOrientation = false
		a.active, a.finished, a.marker = true, false, false
		a.timestamp, a.first, a.last, a.size = packet.Timestamp, packet.SequenceNumber, packet.SequenceNumber, 0
		a.parts = make(map[uint16][]byte)
	}
	if a.finished {
		return nil, nil
	}
	seq := packet.SequenceNumber
	if old, exists := a.parts[seq]; exists {
		if !bytes.Equal(old, packet.Payload) || (packet.Marker != (a.marker && a.end == seq)) {
			a.discard()
			return nil, ErrRTPAssembly
		}
		return nil, nil
	}
	if int16(seq-a.first) < 0 {
		a.first = seq
	}
	if int16(seq-a.last) > 0 {
		a.last = seq
	}
	if int(uint16(a.last-a.first)) >= maxVideoPackets || len(a.parts) >= maxVideoPackets ||
		a.size+len(packet.Payload) > maxReceivedFrame {
		a.discard()
		return nil, ErrRTPAssembly
	}
	if packet.Marker {
		if a.marker && a.end != seq {
			a.discard()
			return nil, ErrRTPAssembly
		}
		a.marker = true
		a.end = seq
		if a.orientationID != 0 {
			// CVO is a negotiated RTP header hint. It carries no identity
			// or media authorization, and no value is used before decryption.
			value := packet.GetExtension(a.orientationID)
			if len(value) == 1 && value[0]&0xf0 == 0 {
				a.markerOrientation, a.markerHasOrientation = value[0]&3, true
			}
		}
	}
	if a.marker && a.end != a.last {
		a.discard()
		return nil, ErrRTPAssembly
	}
	a.parts[seq] = bytes.Clone(packet.Payload)
	a.size += len(packet.Payload)
	if !a.marker || len(a.parts) != int(uint16(a.end-a.first))+1 {
		return nil, nil
	}
	data, err := a.assemble()
	if err != nil {
		// If packets arrived starting in the middle, a later lower sequence can
		// still provide the missing codec header before this bounded frame ages.
		return nil, err
	}
	gap := a.gap || a.deliveredAny && a.first != a.lastDelivered+1
	a.deliveredCurrent, a.deliveredAny, a.gap = true, true, false
	a.lastDelivered = a.end
	a.discard()
	return &encryptedFrame{timestamp: a.timestamp, payload: data, discontinuity: gap, orientation: a.markerOrientation, hasOrientation: a.markerHasOrientation}, nil
}

func (a *frameAssembler) assemble() ([]byte, error) {
	var decoder rtp.Depacketizer
	switch a.codec {
	case mediakey.H264:
		decoder = &codecs.H264Packet{}
	case mediakey.VP8:
		decoder = &codecs.VP8Packet{}
	case mediakey.VP9:
		decoder = &codecs.VP9Packet{}
	default:
		return nil, ErrRTPAssembly
	}
	if !decoder.IsPartitionHead(a.parts[a.first]) {
		return nil, ErrRTPAssembly
	}
	data := make([]byte, 0, a.size)
	inFU := false
	for seq := a.first; ; seq++ {
		raw := a.parts[seq]
		if a.codec == mediakey.H264 {
			if len(raw) == 0 {
				return nil, ErrRTPAssembly
			}
			if raw[0]&0x1f == 28 {
				if len(raw) < 3 {
					return nil, ErrRTPAssembly
				}
				start, end := raw[1]&0x80 != 0, raw[1]&0x40 != 0
				if (start && end) || start == inFU {
					return nil, ErrRTPAssembly
				}
				inFU = !end
			} else if inFU {
				return nil, ErrRTPAssembly
			}
		}
		if a.codec == mediakey.VP9 && (len(raw) == 0 || (raw[0]&0x08 != 0) != (seq == a.first) || (raw[0]&0x04 != 0) != (seq == a.end)) {
			// This adapter consumes one VP9 layer selected for this track. It does
			// not concatenate distinct spatial layers as if they were one frame.
			return nil, ErrRTPAssembly
		}
		part, err := decoder.Unmarshal(raw)
		if err != nil || len(data)+len(part) > maxReceivedFrame {
			return nil, ErrRTPAssembly
		}
		data = append(data, part...)
		if seq == a.end {
			break
		}
	}
	if inFU || len(data) == 0 {
		return nil, ErrRTPAssembly
	}
	return data, nil
}
