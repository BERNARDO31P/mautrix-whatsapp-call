package meowcaller

import (
	"io"
	"sync"
)

// PlayerState is a Player's lifecycle state.
type PlayerState int

const (
	// PlayerIdle means no source is playing (none set, stopped, or finished).
	PlayerIdle PlayerState = iota
	// PlayerPlaying means the active source is streaming into the call.
	PlayerPlaying
	// PlayerPaused means playback is suspended (silence is sent in the meantime).
	PlayerPaused
)

// Player streams an AudioSource into a Call.
// Attach it with Call.Subscribe (or Call.Play as a shortcut); while Playing, the call
// pulls frames from the source on the 60 ms PCM cadence. When a read returns an
// error, including io.EOF, the player returns to PlayerIdle and invokes OnFinish.
type Player struct {
	readMu                  sync.Mutex // serialize source reads without blocking Play or Stop
	mu                      sync.Mutex
	src                     AudioSource
	state                   PlayerState
	onFinish                func()
	sourceGeneration        uint64
	stateGeneration         uint64
	carry                   []float32
	carryGeneration         uint64
	finishedFrameGeneration uint64
}

// NewPlayer returns an idle Player.
func NewPlayer() *Player {
	return &Player{state: PlayerIdle}
}

// Play sets src as the active source and starts playback, replacing (and closing) any
// current source.
func (p *Player) Play(src AudioSource) {
	p.mu.Lock()
	old := p.src
	p.src = src
	p.carry = nil
	p.finishedFrameGeneration = 0
	p.sourceGeneration++
	p.stateGeneration++
	p.state = PlayerPlaying
	p.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
}

// Pause suspends playback; the call sends silence until Resume.
func (p *Player) Pause() {
	p.mu.Lock()
	if p.state == PlayerPlaying {
		p.state = PlayerPaused
		p.carry = nil
		p.stateGeneration++
	}
	p.mu.Unlock()
}

// Resume continues a paused player.
func (p *Player) Resume() {
	p.mu.Lock()
	if p.state == PlayerPaused {
		p.state = PlayerPlaying
		p.stateGeneration++
	}
	p.mu.Unlock()
}

// Stop halts playback and closes the active source.
func (p *Player) Stop() {
	p.mu.Lock()
	old := p.src
	p.src = nil
	p.carry = nil
	p.finishedFrameGeneration = 0
	p.sourceGeneration++
	p.stateGeneration++
	p.state = PlayerIdle
	p.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
}

// State returns the current PlayerState.
func (p *Player) State() PlayerState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

// OnFinish registers a callback fired when the active source finishes or fails (the player
// transitions to PlayerIdle). Replaces any previous callback.
func (p *Player) OnFinish(fn func()) {
	p.mu.Lock()
	p.onFinish = fn
	p.mu.Unlock()
}

// sourceFrameGeneration identifies invalidation of PCM by a real-time source.
func sourceFrameGeneration(src AudioSource) uint64 {
	if source, ok := src.(interface{ AudioFrameGeneration() uint64 }); ok {
		return source.AudioFrameGeneration()
	}
	return 0
}

// nextFrame returns exactly FrameSamples samples or nil for silence. Natural
// EOF drains the padded tail without invalidating already packetized PCM.
// Replacement, pause, stop and decode failure invalidate buffered samples.
func (p *Player) nextFrame() []float32 {
	p.readMu.Lock()
	defer p.readMu.Unlock()
	p.mu.Lock()
	sourceGeneration, stateGeneration := p.sourceGeneration, p.stateGeneration
	p.mu.Unlock()
	for {
		p.mu.Lock()
		if p.sourceGeneration != sourceGeneration || p.stateGeneration != stateGeneration || p.state == PlayerPaused {
			p.mu.Unlock()
			return nil
		}
		src := p.src
		p.mu.Unlock()
		frameGeneration := sourceFrameGeneration(src)
		p.mu.Lock()
		if p.sourceGeneration != sourceGeneration || p.stateGeneration != stateGeneration {
			p.mu.Unlock()
			return nil
		}
		if src != nil && p.carryGeneration != frameGeneration {
			p.carry = nil
		}
		if len(p.carry) >= FrameSamples {
			frame := append([]float32(nil), p.carry[:FrameSamples]...)
			p.carry = p.carry[FrameSamples:]
			if len(p.carry) == 0 {
				p.carry = nil
			}
			p.mu.Unlock()
			return frame
		}
		if p.state != PlayerPlaying || src == nil {
			p.mu.Unlock()
			return nil
		}
		p.mu.Unlock()

		frame, err := src.ReadFrame()
		afterGeneration := sourceFrameGeneration(src)
		p.mu.Lock()
		if p.sourceGeneration != sourceGeneration {
			p.mu.Unlock()
			return nil // Play or Stop owns cleanup, not this stale read.
		}
		admit := p.state == PlayerPlaying && p.stateGeneration == stateGeneration && frameGeneration == afterGeneration
		if err == nil {
			if !admit || len(frame) == 0 {
				if frameGeneration != afterGeneration {
					p.carry = nil
				}
				p.mu.Unlock()
				return nil
			}
			if len(p.carry) == 0 && len(frame) == FrameSamples {
				p.mu.Unlock()
				return frame
			}
			p.carry = append(p.carry, frame...)
			p.carryGeneration = afterGeneration
			p.mu.Unlock()
			continue
		}
		p.src = nil
		p.state = PlayerIdle
		p.finishedFrameGeneration = afterGeneration
		if err == io.EOF && admit {
			p.carry = append(p.carry, frame...)
			if rem := len(p.carry) % FrameSamples; rem != 0 {
				p.carry = append(p.carry, make([]float32, FrameSamples-rem)...)
			}
		} else {
			p.carry = nil
			p.stateGeneration++ // discard any pending Opus PCM on failure
		}
		finish := p.onFinish
		p.mu.Unlock()
		_ = src.Close()
		if finish != nil {
			finish()
		}
		// Loop checks generations again: a callback may replace the source.
		if err != io.EOF || !admit {
			return nil
		}
	}
}
