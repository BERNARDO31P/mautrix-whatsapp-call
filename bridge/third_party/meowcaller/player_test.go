package meowcaller

import (
	"errors"
	"io"
	"testing"
)

// scriptedSource returns its frames in order, then its final error.
type scriptedSource struct {
	frames [][]float32
	final  error
	closed int
}

func (s *scriptedSource) ReadFrame() ([]float32, error) {
	if len(s.frames) == 0 {
		return nil, s.final
	}
	f := s.frames[0]
	s.frames = s.frames[1:]
	return f, nil
}

func (s *scriptedSource) Close() error { s.closed++; return nil }

func ramp(start, n int) []float32 {
	f := make([]float32, n)
	for i := range f {
		f[i] = float32(start + i)
	}
	return f
}

func pullFrames(t *testing.T, p *Player, n int) [][]float32 {
	t.Helper()
	var out [][]float32
	for range n {
		out = append(out, p.nextFrame())
	}
	return out
}

func TestPlayerSplitsOversizeSourceFrames(t *testing.T) {
	p := NewPlayer()
	finished := 0
	p.OnFinish(func() { finished++ })
	p.Play(&scriptedSource{frames: [][]float32{ramp(0, 2*FrameSamples+100)}, final: io.EOF})
	frames := pullFrames(t, p, 4)
	for i := range 3 {
		if len(frames[i]) != FrameSamples {
			t.Fatalf("frame %d has %d samples, want %d", i, len(frames[i]), FrameSamples)
		}
		if frames[i][0] != float32(i*FrameSamples) {
			t.Fatalf("frame %d starts at %v, want %d", i, frames[i][0], i*FrameSamples)
		}
	}
	if frames[2][99] != float32(2*FrameSamples+99) || frames[2][100] != 0 {
		t.Fatal("final partial frame was not kept and zero-padded")
	}
	if frames[3] != nil {
		t.Fatal("player kept sending after the source ended")
	}
	if finished != 1 {
		t.Fatalf("OnFinish fired %d times, want 1", finished)
	}
}

func TestPlayerJoinsShortFramesAndSendsSilenceOnUnderrun(t *testing.T) {
	p := NewPlayer()
	src := &scriptedSource{frames: [][]float32{ramp(0, 500), nil, ramp(500, 500)}, final: io.EOF}
	p.Play(src)
	if f := p.nextFrame(); f != nil {
		t.Fatalf("underrun returned %d samples, want silence", len(f))
	}
	f := p.nextFrame()
	if len(f) != FrameSamples || f[0] != 0 || f[FrameSamples-1] != float32(FrameSamples-1) {
		t.Fatalf("joined frame = len %d, want %d contiguous samples", len(f), FrameSamples)
	}
}

func TestPlayerPassesExactFramesThrough(t *testing.T) {
	p := NewPlayer()
	frame := ramp(0, FrameSamples)
	p.Play(&scriptedSource{frames: [][]float32{frame}, final: io.EOF})
	got := p.nextFrame()
	if len(got) != FrameSamples || &got[0] != &frame[0] {
		t.Fatal("an exact-size frame was copied or changed")
	}
}

func TestPlayerDropsCarryOnReplaceAndError(t *testing.T) {
	p := NewPlayer()
	p.Play(&scriptedSource{frames: [][]float32{ramp(0, FrameSamples+10)}, final: io.EOF})
	p.nextFrame()
	p.Play(&scriptedSource{frames: [][]float32{ramp(5000, FrameSamples)}, final: io.EOF})
	if f := p.nextFrame(); len(f) != FrameSamples || f[0] != 5000 {
		t.Fatal("the replaced source's leftover samples were played")
	}

	p.Play(&scriptedSource{frames: [][]float32{ramp(0, FrameSamples+10)}, final: errors.New("decode")})
	p.nextFrame()
	if f := p.nextFrame(); f != nil {
		t.Fatalf("a failed source left %d samples behind", len(f))
	}
}

func TestPlayerNaturalEOFDoesNotInvalidateOpusTail(t *testing.T) {
	p := NewPlayer()
	p.Play(&generationAudioSource{frame: ramp(1, 500), err: io.EOF})
	before := opusGeneration(p)
	var packetizer opusPCMPacketizer
	for i := 0; i < 3; i++ {
		frame := packetizer.next(320, p.nextFrame)
		if opusGeneration(p) != before {
			t.Fatal("natural EOF invalidated buffered PCM")
		}
		for j, sample := range frame {
			want := float32(0)
			if i*320+j < 500 {
				want = float32(i*320 + j + 1)
			}
			if sample != want {
				t.Fatalf("sample %d = %v, want %v", i*320+j, sample, want)
			}
		}
	}
	if p.State() != PlayerIdle {
		t.Fatal("EOF did not end source ownership")
	}
}

func TestPlayerFinishCallbackReplacementInvalidatesTail(t *testing.T) {
	p := NewPlayer()
	p.OnFinish(func() { p.Play(&scriptedSource{frames: [][]float32{ramp(5000, FrameSamples)}, final: io.EOF}) })
	p.Play(&generationAudioSource{frame: []float32{3}, err: io.EOF})
	if f := p.nextFrame(); f != nil {
		t.Fatal("replaced EOF tail admitted")
	}
	if f := p.nextFrame(); len(f) != FrameSamples || f[0] != 5000 {
		t.Fatal("replacement lost")
	}
}

func TestPlayerDropsPartialCarryAcrossPause(t *testing.T) {
	p := NewPlayer()
	p.Play(&scriptedSource{frames: [][]float32{ramp(1, 500), nil, ramp(5000, FrameSamples)}, final: io.EOF})
	if f := p.nextFrame(); f != nil {
		t.Fatal("expected underrun")
	}
	p.Pause()
	p.Resume()
	if f := p.nextFrame(); len(f) != FrameSamples || f[0] != 5000 {
		t.Fatal("stale carry after pause")
	}
}

type changingFrameSource struct {
	*scriptedSource
	generation uint64
}

func (s *changingFrameSource) AudioFrameGeneration() uint64 { return s.generation }

func TestPlayerDropsPartialCarryWhenSourceGenerationChanges(t *testing.T) {
	p := NewPlayer()
	s := &changingFrameSource{scriptedSource: &scriptedSource{
		frames: [][]float32{ramp(1, 500), nil, ramp(5000, FrameSamples)}, final: io.EOF,
	}}
	p.Play(s)
	if f := p.nextFrame(); f != nil {
		t.Fatal("expected underrun")
	}
	s.generation++
	if f := p.nextFrame(); len(f) != FrameSamples || f[0] != 5000 {
		t.Fatal("stale carry after source invalidation")
	}
}

func TestPlayerNaturalEOFPreservesSourceFrameGeneration(t *testing.T) {
	p := NewPlayer()
	s := &changingFrameSource{scriptedSource: &scriptedSource{frames: [][]float32{ramp(1, 500)}, final: io.EOF}, generation: 3}
	p.Play(s)
	before := opusGeneration(p)
	if f := p.nextFrame(); len(f) != FrameSamples || f[499] != 500 || f[500] != 0 {
		t.Fatal("final samples lost")
	}
	if before != opusGeneration(p) {
		t.Fatal("natural EOF invalidated source generation")
	}
}
