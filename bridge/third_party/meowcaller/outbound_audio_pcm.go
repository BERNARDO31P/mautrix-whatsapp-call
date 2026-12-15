package meowcaller

import "sync/atomic"

// The low bit is the mute state; the remaining bits distinguish even a complete
// mute/unmute cycle that occurred between two media ticks.
type microphoneSnapshot uint64

func (s microphoneSnapshot) muted() bool { return s&1 != 0 }

type localMicrophoneState struct{ value atomic.Uint64 }

func (m *localMicrophoneState) snapshot() microphoneSnapshot {
	return microphoneSnapshot(m.value.Load())
}

func (m *localMicrophoneState) set(muted bool) {
	for {
		old := m.snapshot()
		if old.muted() == muted {
			return
		}
		next := (uint64(old) &^ 1) + 2
		if muted {
			next |= 1
		}
		if m.value.CompareAndSwap(uint64(old), next) {
			return
		}
	}
}

type audioSendGeneration struct {
	player opusPlayerGeneration
	mute   microphoneSnapshot
}

type outboundAudioPCM struct {
	packetizer opusPCMPacketizer
	generation audioSendGeneration
}

func (p *outboundAudioPCM) invalidate() { p.packetizer.reset() }

// Consume PCM at its normal pace while muted, but never pass it to the encoder.
// A generation change discards all outstanding packetizer samples.
func (p *outboundAudioPCM) next(samples int, opus bool, snapshot func() audioSendGeneration) ([]float32, audioSendGeneration) {
	g := snapshot()
	if p.generation != g {
		p.invalidate()
		p.generation = g
	}
	read := func() []float32 {
		if g.player.player == nil {
			return nil
		}
		return g.player.player.nextFrame()
	}
	var frame []float32
	if opus {
		frame = p.packetizer.next(samples, read)
	} else {
		frame = read()
	}
	if current := snapshot(); current != g {
		p.invalidate()
		p.generation = current
		return make([]float32, samples), current
	}
	if g.mute.muted() || len(frame) != samples {
		frame = make([]float32, samples)
	}
	return frame, g
}
