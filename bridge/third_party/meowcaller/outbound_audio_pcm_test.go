package meowcaller

import (
	"io"
	"testing"
)

func TestOutboundAudioMuteInvalidatesOpusTail(t *testing.T) {
	player := NewPlayer()
	player.Play(&scriptedSource{frames: [][]float32{ramp(1, FrameSamples), ramp(10001, FrameSamples), ramp(20001, FrameSamples)}, final: io.EOF})
	var mute localMicrophoneState
	var pcm outboundAudioPCM
	snapshot := func() audioSendGeneration {
		return audioSendGeneration{player: opusGeneration(player), mute: mute.snapshot()}
	}
	frame, before := pcm.next(320, true, snapshot)
	if frame[0] != 1 {
		t.Fatal("first packet lost")
	}
	mute.set(true)
	frame, muted := pcm.next(320, true, snapshot)
	if before == muted || !muted.mute.muted() {
		t.Fatal("mute did not invalidate generation")
	}
	for _, v := range frame {
		if v != 0 {
			t.Fatal("muted PCM was not silent")
		}
	}
	mute.set(false)
	frame, after := pcm.next(320, true, snapshot)
	if after == before || after == muted || frame[0] != 20001 {
		t.Fatalf("unmute replayed old PCM: %v", frame[0])
	}
}

func TestOutboundAudioRapidMuteCycleInvalidatesOpusTail(t *testing.T) {
	player := NewPlayer()
	player.Play(&scriptedSource{frames: [][]float32{ramp(1, FrameSamples), ramp(10001, FrameSamples)}, final: io.EOF})
	var mute localMicrophoneState
	var pcm outboundAudioPCM
	snapshot := func() audioSendGeneration {
		return audioSendGeneration{player: opusGeneration(player), mute: mute.snapshot()}
	}
	_, before := pcm.next(320, true, snapshot)
	mute.set(true)
	mute.set(false)
	frame, after := pcm.next(320, true, snapshot)
	if before == after || frame[0] != 10001 {
		t.Fatal("rapid mute/unmute reused queued audio")
	}
}

func TestOutboundAudioMlowMuteSilencesFrame(t *testing.T) {
	player := NewPlayer()
	player.Play(&scriptedSource{frames: [][]float32{ramp(1, FrameSamples), ramp(10001, FrameSamples)}, final: io.EOF})
	var mute localMicrophoneState
	mute.set(true)
	var pcm outboundAudioPCM
	snapshot := func() audioSendGeneration {
		return audioSendGeneration{player: opusGeneration(player), mute: mute.snapshot()}
	}
	frame, _ := pcm.next(FrameSamples, false, snapshot)
	for _, v := range frame {
		if v != 0 {
			t.Fatal("muted MLow PCM was not silent")
		}
	}
	mute.set(false)
	frame, _ = pcm.next(FrameSamples, false, snapshot)
	if frame[0] != 10001 {
		t.Fatal("MLow did not resume at the live source position")
	}
}

func TestOutboundAudioMuteDuringRead(t *testing.T) {
	player := NewPlayer()
	player.Play(&scriptedSource{frames: [][]float32{ramp(1, FrameSamples)}, final: io.EOF})
	var mute localMicrophoneState
	var pcm outboundAudioPCM
	calls := 0
	snapshot := func() audioSendGeneration {
		calls++
		if calls == 2 {
			mute.set(true)
		}
		return audioSendGeneration{player: opusGeneration(player), mute: mute.snapshot()}
	}
	frame, g := pcm.next(320, true, snapshot)
	if !g.mute.muted() || len(pcm.packetizer.pending) != 0 {
		t.Fatal("in-flight generation was not invalidated")
	}
	for _, v := range frame {
		if v != 0 {
			t.Fatal("old in-flight PCM reached output")
		}
	}
}
