package meowcaller

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"sync/atomic"
)

// AudioSource and AudioSink exchange 16 kHz mono float32 PCM in 60 ms frames.
// The media layer adapts this format to the negotiated wire codec; built-in
// sources convert other audio formats to the public PCM format.
const (
	// SampleRate is the codec's fixed sample rate (16 kHz mono).
	SampleRate = 16000
	// FrameSamples is the per-frame sample count (60 ms at 16 kHz).
	FrameSamples = 960
)

var errSourceClosed = errors.New("meowcaller: audio source closed")

// AudioSource yields successive 16 kHz mono PCM frames of FrameSamples to play into a
// call. ReadFrame returns io.EOF when the source is exhausted (a Player then fires
// OnFinish). Built-in sources decode WAV/MP3/Opus/raw PCM; attach one to a call via a
// Player (Call.Subscribe / Call.Play).
type AudioSource interface {
	// ReadFrame returns the next FrameSamples-long mono frame, or io.EOF at the end.
	ReadFrame() ([]float32, error)
	// Close releases any decoder/file resources. Safe to call more than once.
	Close() error
}

// AudioSink consumes the 16 kHz mono PCM frames decoded from the peer's audio. Attach
// one with Call.Receive; built-ins record to a WAV file or forward to a callback. A
// CGO Speaker() sink lives in the meowcaller/audio/malgo subpackage.
type AudioSink interface {
	// WriteFrame consumes one decoded mono frame from the peer.
	WriteFrame(frame []float32) error
	// Close flushes and releases the sink. Safe to call more than once.
	Close() error
}

// GroupPlayoutSink is an optional AudioSink extension for buffering mixed
// group PCM. current is a local provider ownership check, safe to use on the
// consumer thread. Check again before transport; it cannot recall bytes
// already sent. Existing synchronous AudioSinks need not implement this.
type GroupPlayoutSink interface {
	AudioSink
	WriteGroupPCM(frame []float32, current func() bool) error
}

// SinkFunc adapts a plain function to an AudioSink (Close is a no-op).
type SinkFunc func(frame []float32)

// WriteFrame calls f.
func (f SinkFunc) WriteFrame(frame []float32) error { f(frame); return nil }

// Close is a no-op for SinkFunc.
func (f SinkFunc) Close() error { return nil }

// pcmS16Source plays raw signed-16-bit little-endian mono PCM at 16 kHz from r,
// chunked into FrameSamples frames (zero-padding the final partial frame). It is the
// substrate the WAV/MP3/Opus decoders feed once they have produced 16 kHz mono PCM.
type pcmS16Source struct {
	r      io.ReadCloser
	buf    []byte
	readMu sync.Mutex
	closed atomic.Bool
}

// PCMStream plays raw s16le mono 16 kHz PCM read from r. The caller must close
// the source after use; Player does this automatically when playback ends.
// To interrupt a pending read, r must support
// concurrent Read and Close and its Close must unblock Read (for example io.PipeReader).
func PCMStream(r io.ReadCloser) AudioSource {
	return &pcmS16Source{r: r, buf: make([]byte, FrameSamples*2)}
}

// ReadFrame reads one frame of s16le PCM and converts it to float32 in [-1, 1).
func (s *pcmS16Source) ReadFrame() ([]float32, error) {
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if s.closed.Load() || s.r == nil {
		return nil, errSourceClosed
	}
	n, err := io.ReadFull(s.r, s.buf)
	if s.closed.Load() {
		return nil, errSourceClosed
	}
	if n == 0 {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, err
	}
	for i := n; i < len(s.buf); i++ { // zero-pad a trailing partial frame
		s.buf[i] = 0
	}
	frame := make([]float32, FrameSamples)
	for i := range frame {
		frame[i] = float32(int16(binary.LittleEndian.Uint16(s.buf[2*i:]))) / 32768.0
	}
	if err == io.ErrUnexpectedEOF {
		err = nil // emit this last (padded) frame; next call returns EOF
	}
	return frame, err
}

// Close closes the underlying reader.
func (s *pcmS16Source) Close() error {
	// Do not wait for readMu: Close may be what unblocks ReadFrame.
	if !s.closed.CompareAndSwap(false, true) || s.r == nil {
		return nil
	}
	return s.r.Close()
}
