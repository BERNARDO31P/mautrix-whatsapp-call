// Package video adapts bounded, authenticated encoded video frames to the
// existing FFmpeg runtime dependency. It does not make call admission or
// participant identity decisions.
package video

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/pion/rtp/codecs/vp9"
)

var ErrFormat = errors.New("unsupported or malformed MatrixRTC video stream")

type Codec uint8

const (
	H264 Codec = iota + 1
	VP8
	VP9
	maxAccessUnit    = 8 << 20
	maxDecoderPixels = 4096 * 2304
	maxTicks         = (1 << 33) - 1
)

type Geometry struct{ Width, Height int }

func (g Geometry) valid() bool {
	return g.Width > 0 && g.Height > 0 && g.Width <= 8192 && g.Height <= 8192 && g.Width*g.Height <= maxDecoderPixels
}

// Frame timestamps are relative 90 kHz ticks unwrapped by the call owner.
// Data is one complete compressed access unit, not an RTP payload.
type Frame struct {
	Data  []byte
	Ticks uint64
}

type accessInfo struct {
	key, picture, willDisplay bool
	size                      Geometry
}

// annexBInfo recognizes access units with interoperable inline SPS/PPS/IDR,
// and does not scan over start-code emulation prevention bytes.
func annexBInfo(b []byte) (accessInfo, error) {
	var out accessInfo
	prefix := func(i int) int {
		if i+3 <= len(b) && b[i] == 0 && b[i+1] == 0 {
			if b[i+2] == 1 {
				return 3
			}
			if i+4 <= len(b) && b[i+2] == 0 && b[i+3] == 1 {
				return 4
			}
		}
		return 0
	}
	if prefix(0) == 0 {
		return out, ErrFormat
	}
	var sps, pps, idr bool
	for i := 0; i < len(b); {
		p := prefix(i)
		if p == 0 {
			i++
			continue
		}
		i += p
		if i+1 >= len(b) || b[i]&0x80 != 0 {
			return out, ErrFormat
		}
		switch b[i] & 31 {
		case 1, 2, 3, 4:
			out.picture = true
		case 5:
			out.picture = true
			// Parameter sets must have occurred before the IDR.
			idr = idr || sps && pps
		case 7:
			sps = true
		case 8:
			pps = true
		case 0, 24, 25, 26, 27, 28, 29, 30, 31:
			return out, ErrFormat
		}
		i++
	}
	out.key, out.willDisplay = idr, out.picture
	return out, nil
}

func inspect(codec Codec, b []byte) (accessInfo, error) {
	if len(b) < 3 || len(b) > maxAccessUnit {
		return accessInfo{}, ErrFormat
	}
	switch codec {
	case H264:
		return annexBInfo(b)
	case VP8:
		key := b[0]&1 == 0
		display := b[0]&0x10 != 0
		info := accessInfo{key: key, picture: true, willDisplay: display}
		if key {
			if len(b) < 10 || b[3] != 0x9d || b[4] != 1 || b[5] != 0x2a {
				return accessInfo{}, ErrFormat
			}
			info.size = Geometry{int(binary.LittleEndian.Uint16(b[6:8]) & 0x3fff), int(binary.LittleEndian.Uint16(b[8:10]) & 0x3fff)}
			if !info.size.valid() {
				return accessInfo{}, ErrFormat
			}
		}
		return info, nil
	case VP9:
		var head vp9.Header
		if err := head.Unmarshal(b); err != nil {
			return accessInfo{}, ErrFormat
		}
		info := accessInfo{picture: true, willDisplay: head.ShowFrame || head.ShowExistingFrame}
		if !head.NonKeyFrame && !head.ShowExistingFrame {
			if head.FrameSize == nil {
				return accessInfo{}, ErrFormat
			}
			info.size = Geometry{int(head.FrameSize.FrameWidthMinus1) + 1, int(head.FrameSize.FrameHeightMinus1) + 1}
			info.key = true
			if !info.size.valid() {
				return accessInfo{}, ErrFormat
			}
		}
		// A VP9 superframe may contain a hidden reference followed by a
		// shown picture. Retain metadata for it, not just the first header.
		if b[len(b)-1]&0xe0 == 0xc0 {
			marker := b[len(b)-1]
			count, width := int(marker&7)+1, int((marker>>3)&3)+1
			start := len(b) - 2 - count*width
			if start >= 0 && b[start] == marker {
				pos, sum, displayed := start+1, uint64(0), 0
				for i := 0; i < count; i++ {
					var size uint64
					for j := 0; j < width; j++ {
						size |= uint64(b[pos]) << (8 * j)
						pos++
					}
					end := sum + size
					if size == 0 || end > uint64(start) {
						return accessInfo{}, ErrFormat
					}
					var sub vp9.Header
					if sub.Unmarshal(b[sum:end]) != nil {
						return accessInfo{}, ErrFormat
					}
					if sub.ShowFrame || sub.ShowExistingFrame {
						displayed++
					}
					sum = end
				}
				if sum != uint64(start) || displayed > 1 {
					return accessInfo{}, ErrFormat
				}
				info.willDisplay = displayed == 1
			}
		}
		return info, nil
	default:
		return accessInfo{}, ErrFormat
	}
}

// CanStart requires a complete independent picture. A new process cannot
// start from a reference to the preceding decoder generation.
func CanStart(codec Codec, encoded []byte) bool {
	info, err := inspect(codec, encoded)
	return err == nil && info.key && info.willDisplay
}

func ivfHeader(codec Codec, size Geometry) []byte {
	h := make([]byte, 32)
	copy(h, "DKIF")
	binary.LittleEndian.PutUint16(h[6:], 32)
	switch codec {
	case VP8:
		copy(h[8:], "VP80")
	case VP9:
		copy(h[8:], "VP90")
	}
	binary.LittleEndian.PutUint16(h[12:], uint16(size.Width))
	binary.LittleEndian.PutUint16(h[14:], uint16(size.Height))
	binary.LittleEndian.PutUint32(h[16:], 90000) // denominator
	binary.LittleEndian.PutUint32(h[20:], 1)     // numerator
	// A live stream does not announce a total count in advance.
	return h
}

func packet(codec Codec, frame Frame, head []byte) []byte {
	if codec != H264 {
		b := make([]byte, len(head)+12+len(frame.Data))
		copy(b, head)
		binary.LittleEndian.PutUint32(b[len(head):], uint32(len(frame.Data)))
		binary.LittleEndian.PutUint64(b[len(head)+4:], frame.Ticks)
		copy(b[len(head)+12:], frame.Data)
		return b
	}
	const chunk = 65520
	out := make([]byte, 0, len(frame.Data)+14+len(frame.Data)/chunk*9)
	pts := frame.Ticks
	for i := 0; i < len(frame.Data); i += chunk {
		end := min(i+chunk, len(frame.Data))
		headerLen := 3
		if i == 0 {
			headerLen += 5
		}
		out = append(out, 0, 0, 1, 0xe0)
		out = binary.BigEndian.AppendUint16(out, uint16(end-i+headerLen))
		if i == 0 {
			out = append(out, 0x80, 0x80, 5,
				0x21|(byte(pts>>29)&14), byte(pts>>22), 1|(byte(pts>>14)&254), byte(pts>>7), 1|(byte(pts<<1)&254))
		} else {
			out = append(out, 0x80, 0, 0)
		}
		out = append(out, frame.Data[i:end]...)
	}
	return out
}

// Clock maps the wrapping RTP clock to increasing generation-local timestamps.
// The random RTP origin never becomes FFmpeg timeline or user-visible time.
type Clock struct {
	started bool
	last    uint32
	ticks   uint64
}

func (c *Clock) Advance(ts uint32) (uint64, time.Duration, error) {
	if !c.started {
		c.last, c.started = ts, true
		return 0, time.Second / 30, nil
	}
	delta := ts - c.last
	if delta == 0 || delta > 90000 || c.ticks+uint64(delta) > maxTicks {
		return 0, 0, ErrFormat
	}
	c.ticks += uint64(delta)
	c.last = ts
	return c.ticks, time.Duration(delta) * time.Second / 90000, nil
}

var (
	ErrScope         = errors.New("MatrixRTC video generation is no longer current")
	ErrDiscontinuity = errors.New("MatrixRTC video requires a new codec generation and independent keyframe")
	ErrFrameDeadline = fmt.Errorf("%w: frame exceeded the codec deadline", ErrDiscontinuity)
	ErrPipeline      = errors.New("MatrixRTC video codec did not produce a complete current frame")
)
