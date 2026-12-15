package meowcaller

import "testing"

type constantFrameParticipantDecoder struct {
	value float32
}

func (d *constantFrameParticipantDecoder) Decode([]byte) []float32 {
	return constantPCM(FrameSamples, d.value)
}

func constantPCM(samples int, value float32) []float32 {
	pcm := make([]float32, samples)
	for i := range pcm {
		pcm[i] = value
	}
	return pcm
}

func testScopedAudioMixer() (*participantAudioMixer, groupAudioScope) {
	m := newParticipantAudioMixer()
	scope := groupAudioScope{rosterGeneration: 1}
	m.ReconcileScope(scope)
	return m, scope
}

func TestParticipantAudioMixerPreservesSingleSpeakerGainAfterPrefill(t *testing.T) {
	mixer, scope := testScopedAudioMixer()
	if !mixer.AddScoped(scope, "peer", constantPCM(FrameSamples, 0.25)) {
		t.Fatal("first peer frame was rejected")
	}
	if chunk, _, ok := mixer.MixChunk(); ok || chunk != nil {
		t.Fatalf("mix before prefill = (%d samples, %v), want no chunk", len(chunk), ok)
	}
	if !mixer.AddScoped(scope, "peer", constantPCM(FrameSamples, 0.25)) {
		t.Fatal("second peer frame was rejected")
	}
	chunk, _, ok := mixer.MixChunk()
	if !ok || len(chunk) != participantAudioMixChunkSamples {
		t.Fatalf("mixed chunk = (%d samples, %v)", len(chunk), ok)
	}
	for i, sample := range chunk {
		if sample != 0.25 {
			t.Fatalf("single-speaker sample %d = %f, want 0.25", i, sample)
		}
	}
}

func TestParticipantAudioMixerSumsConcurrentStreamsAndClamps(t *testing.T) {
	mixer, scope := testScopedAudioMixer()
	peer := constantPCM(participantAudioMixerPrefillSamples, 0.4)
	added := constantPCM(participantAudioMixerPrefillSamples, 0.7)
	for i := 1; i < len(peer); i += 2 {
		peer[i] = -0.6
		added[i] = -0.7
	}
	mixer.AddScoped(scope, "peer", peer)
	mixer.AddScoped(scope, "added", added)

	chunk, _, ok := mixer.MixChunk()
	if !ok || len(chunk) != participantAudioMixChunkSamples {
		t.Fatalf("mixed chunk = (%d samples, %v)", len(chunk), ok)
	}
	for i, sample := range chunk {
		want := float32(1)
		if i%2 == 1 {
			want = -1
		}
		if sample != want {
			t.Fatalf("mixed sample %d = %f, want %f", i, sample, want)
		}
	}
}

func TestParticipantAudioMixerDoesNotBlockStartedPeerForUnreadyParticipant(t *testing.T) {
	mixer, scope := testScopedAudioMixer()
	mixer.AddScoped(scope, "peer", constantPCM(participantAudioMixerPrefillSamples, 0.2))
	mixer.AddScoped(scope, "added", constantPCM(FrameSamples, 0.7))

	chunk, _, ok := mixer.MixChunk()
	if !ok {
		t.Fatal("started peer was blocked by an unready added participant")
	}
	for i, sample := range chunk {
		if sample != 0.2 {
			t.Fatalf("peer-only sample %d = %f, want 0.2", i, sample)
		}
	}

	mixer.AddScoped(scope, "added", constantPCM(FrameSamples, 0.7))
	chunk, _, ok = mixer.MixChunk()
	if !ok {
		t.Fatal("ready participants did not produce a chunk")
	}
	for i, sample := range chunk {
		if sample != 0.9 {
			t.Fatalf("joined sample %d = %f, want 0.9", i, sample)
		}
	}
}

func TestParticipantAudioMixerRetainRemovesAndGatesDepartedParticipant(t *testing.T) {
	mixer, scope := testScopedAudioMixer()
	mixer.Retain(scope, []string{"peer", "added"})
	mixer.AddScoped(scope, "peer", constantPCM(participantAudioMixerPrefillSamples, 0.2))
	mixer.AddScoped(scope, "added", constantPCM(participantAudioMixerPrefillSamples, 0.8))

	mixer.Retain(scope, []string{"peer"})
	if mixer.AddScoped(scope, "added", constantPCM(FrameSamples, 0.8)) {
		t.Fatal("late departed-participant PCM was accepted")
	}
	chunk, _, ok := mixer.MixChunk()
	if !ok {
		t.Fatal("remaining peer did not produce a chunk")
	}
	for i, sample := range chunk {
		if sample != 0.2 {
			t.Fatalf("post-departure sample %d = %f, want peer-only 0.2", i, sample)
		}
	}
}

func TestParticipantAudioMixerBoundsQueueByDroppingOldestAudio(t *testing.T) {
	mixer, scope := testScopedAudioMixer()
	pcm := append(
		constantPCM(FrameSamples, 0.1),
		constantPCM(participantAudioMixerMaxSamples, 0.5)...,
	)
	if !mixer.AddScoped(scope, "peer", pcm) {
		t.Fatal("peer PCM was rejected")
	}
	pcm[FrameSamples] = 0.9

	// A smaller addition must also discard exactly the oldest samples.
	if !mixer.AddScoped(scope, "peer", constantPCM(FrameSamples, 0.75)) {
		t.Fatal("additional peer PCM was rejected")
	}
	if got := len(mixer.streams["peer"].samples()); got != participantAudioMixerMaxSamples {
		t.Fatalf("queue length = %d, want %d", got, participantAudioMixerMaxSamples)
	}

	chunk, _, ok := mixer.MixChunk()
	if !ok {
		t.Fatal("bounded queue did not produce a chunk")
	}
	for i, sample := range chunk {
		if sample != 0.5 {
			t.Fatalf("bounded sample %d = %f, want retained newest audio 0.5", i, sample)
		}
	}
	for offset := participantAudioMixChunkSamples; offset < participantAudioMixerMaxSamples; offset += participantAudioMixChunkSamples {
		chunk, _, ok = mixer.MixChunk()
		if !ok || len(chunk) != participantAudioMixChunkSamples {
			t.Fatalf("missing queued chunk at offset %d", offset)
		}
		want := float32(0.5)
		if offset >= participantAudioMixerMaxSamples-FrameSamples {
			want = 0.75
		}
		for i, sample := range chunk {
			if sample != want {
				t.Fatalf("sample %d = %f, want %f", offset+i, sample, want)
			}
		}
	}
	if chunk, _, ok = mixer.MixChunk(); ok || chunk != nil {
		t.Fatal("empty queue produced audio")
	}
}

func TestParticipantReceiveRegistryFeedsAddedParticipantMixer(t *testing.T) {
	callKey := iota32()
	self := mediaTestJID("111111111111111", 14)
	peer := mediaTestJID("222222222222222", 0)
	added := mediaTestJID("333333333333333", 43)
	pending := mediaTestJID("444444444444444", 63)
	decoderIndex := 0
	registry, err := newParticipantReceiveRegistry("CID", callKey, self.String(), peer.String(), func() participantAudioDecoder {
		decoderIndex++
		value := float32(0.2)
		if decoderIndex == 2 {
			value = 0.7
		}
		return &constantFrameParticipantDecoder{value: value}
	})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	if err = registry.ApplyGroupUpdate(mediaTestGroupUpdate(self, peer, added, pending, 16, true)); err != nil {
		t.Fatalf("apply group update: %v", err)
	}
	mixer := newParticipantAudioMixer()
	registry.setMediaEpochObserver(func(_ ParticipantMediaEpoch, scope groupAudioScope) { mixer.ReconcileScope(scope) })
	ids, scope := registry.activeParticipantAudioSnapshot()
	mixer.Retain(scope, ids)
	peerSender, _ := newTestParticipantAudioSender(t, callKey, self, peer)
	addedSender, _ := newTestParticipantAudioSender(t, callKey, self, added)
	for range 2 {
		peerPacket, err := peerSender.ProtectAudio([]byte{0x11})
		if err != nil {
			t.Fatal(err)
		}
		peerAudio, ok := registry.DecodeAudio(peerPacket)
		if !ok || !mixer.AddScoped(peerAudio.MixScope, peerAudio.ParticipantID, peerAudio.PCM) {
			t.Fatal("original-peer media did not reach mixer")
		}
		if _, ok := registry.DecodeAudio(peerPacket); ok {
			t.Fatal("duplicate peer packet reached mixer")
		}
		addedPacket, err := addedSender.ProtectAudio([]byte{0x22})
		if err != nil {
			t.Fatal(err)
		}
		addedAudio, ok := registry.DecodeAudio(addedPacket)
		if !ok || !mixer.AddScoped(addedAudio.MixScope, addedAudio.ParticipantID, addedAudio.PCM) {
			t.Fatal("added-participant media did not reach mixer")
		}
		if _, ok := registry.DecodeAudio(addedPacket); ok {
			t.Fatal("duplicate added packet reached mixer")
		}
	}
	chunk, _, ok := mixer.MixChunk()
	if !ok {
		t.Fatal("participant media did not produce mixed playout")
	}
	for i, sample := range chunk {
		if sample != 0.9 {
			t.Fatalf("registry-to-mixer sample %d = %f, want 0.9", i, sample)
		}
	}
}

func TestParticipantAudioSinkFramerPreservesPublicFrameContract(t *testing.T) {
	var framer participantAudioSinkFramer
	for chunkIndex := range FrameSamples / participantAudioMixChunkSamples {
		chunk := constantPCM(participantAudioMixChunkSamples, float32(chunkIndex+1)/10)
		frame, ok := framer.Push(groupAudioScope{rosterGeneration: 1}, chunk)
		if chunkIndex < FrameSamples/participantAudioMixChunkSamples-1 {
			if ok || frame != nil {
				t.Fatalf("sink frame became ready after chunk %d", chunkIndex)
			}
			continue
		}
		if !ok || len(frame) != FrameSamples {
			t.Fatalf("public sink frame = (%d samples, %v), want (%d, true)", len(frame), ok, FrameSamples)
		}
		for i, sample := range frame {
			want := float32(i/participantAudioMixChunkSamples+1) / 10
			if sample != want {
				t.Fatalf("public sink sample %d = %f, want %f", i, sample, want)
			}
		}
	}
}

func TestParticipantAudioMixerTransitionWaitsForSecondRemote(t *testing.T) {
	playout := newAudioPlayoutBuffer()
	sink := &playoutTestSink{}
	if _, err := playout.Push(0, constantPCM(FrameSamples, 0.2), sink); err != nil {
		t.Fatal(err)
	}
	if _, err := playout.Push(FrameSamples, constantPCM(FrameSamples, 0.3), sink); err != nil {
		t.Fatal(err)
	}
	if shouldStartParticipantMixing([]string{"peer"}) {
		t.Fatal("invite-stage roster with one remote enabled group mixing")
	}
	if len(sink.frames) != 0 || playout.pending == nil || len(playout.prefill) != 1 {
		t.Fatal("invite-stage roster disturbed buffered direct audio")
	}
	if !shouldStartParticipantMixing([]string{"peer", "added"}) {
		t.Fatal("connected second remote did not enable group mixing")
	}
	if err := playout.Drain(sink); err != nil {
		t.Fatalf("transition drain: %v", err)
	}
	if got := frameLengths(sink.frames); len(got) != 2 || got[0] != FrameSamples || got[1] != FrameSamples {
		t.Fatalf("transition handoff frames = %v, want [%d %d]", got, FrameSamples, FrameSamples)
	}
}

func TestParticipantAudioMixerRejectsPreviousRosterOrKeyScope(t *testing.T) {
	for _, candidate := range []struct {
		name string
		next groupAudioScope
	}{
		{"roster", groupAudioScope{rosterGeneration: 4, keyTransaction: 7}},
		{"key", groupAudioScope{rosterGeneration: 3, keyTransaction: 8}},
		{"retired", groupAudioScope{}},
	} {
		t.Run(candidate.name, func(t *testing.T) {
			previous := groupAudioScope{rosterGeneration: 3, keyTransaction: 7}
			m := newParticipantAudioMixer()
			m.ReconcileScope(previous)
			old := constantPCM(participantAudioMixerPrefillSamples, 0.75)
			if !m.AddScoped(previous, "same-device", old) {
				t.Fatal("current audio rejected before transition")
			}
			m.ReconcileScope(candidate.next)
			if chunk, _, ok := m.MixChunk(); ok || len(chunk) != 0 {
				t.Errorf("queued old audio survived scope change: %v, %v", len(chunk), ok)
			}
			if m.AddScoped(previous, "same-device", old) {
				t.Error("a late old group packet reentered the mix")
			}
			if candidate.next.rosterGeneration != 0 {
				fresh := constantPCM(participantAudioMixerPrefillSamples, 0.25)
				if !m.AddScoped(candidate.next, "same-device", fresh) {
					t.Fatal("new group scope could not recover")
				}
				chunk, _, ok := m.MixChunk()
				if !ok || len(chunk) == 0 || chunk[0] != 0.25 {
					t.Errorf("new scope combined different epochs: %v, %v", chunk, ok)
				}
			}
		})
	}
}

func TestParticipantAudioScopeFencesLateRosterAndPartialFrame(t *testing.T) {
	m, old := testScopedAudioMixer()
	next := groupAudioScope{rosterGeneration: old.rosterGeneration + 1, keyTransaction: 7}
	m.ReconcileScope(next)
	m.Retain(next, []string{"current"})
	m.Retain(old, []string{"retired"})
	if !m.AddScoped(next, "current", constantPCM(participantAudioMixerPrefillSamples, 0.5)) || m.AddScoped(next, "retired", []float32{0.5}) {
		t.Fatal("late keepalive overrode the current participant list")
	}
	var f participantAudioSinkFramer
	if _, ok := f.Push(old, constantPCM(FrameSamples-participantAudioMixChunkSamples, 0.75)); ok {
		t.Fatal("incomplete old audio became a frame")
	}
	for i := 0; i < FrameSamples/participantAudioMixChunkSamples; i++ {
		frame, ok := f.Push(next, constantPCM(participantAudioMixChunkSamples, 0.25))
		if i+1 == FrameSamples/participantAudioMixChunkSamples {
			if !ok || len(frame) != FrameSamples {
				t.Fatal("fresh scope could not build a frame")
			}
			for _, v := range frame {
				if v != 0.25 {
					t.Fatal("mixed frame contained samples from the prior scope")
				}
			}
		} else if ok {
			t.Fatal("partial old frame was reused in new scope")
		}
	}
}

func TestParticipantAudioMixerSteadyStateOnlyAllocatesOutput(t *testing.T) {
	m, scope := testScopedAudioMixer()
	// Stable stream topology, re-prime buffers without adding or measuring
	// decode/queue work. The frame result is the only required allocation.
	m.AddScoped(scope, "c", []float32{1e-8})
	m.AddScoped(scope, "a", []float32{1})
	m.AddScoped(scope, "b", []float32{-1})
	pending := map[string][]float32{
		"a": constantPCM(participantAudioMixChunkSamples, 1),
		"b": constantPCM(participantAudioMixChunkSamples, -1),
		"c": constantPCM(participantAudioMixChunkSamples, 1e-8),
	}
	allocations := testing.AllocsPerRun(100, func() {
		for id, queue := range m.streams {
			queue.pending, queue.started = pending[id], true
		}
		chunk, epoch, ok := m.MixChunk()
		if !ok || epoch != scope || chunk[0] != 1e-8 {
			t.Fatal("mix changed stable summation order or ownership")
		}
	})
	if allocations > 1 {
		t.Fatalf("stable mixer allocated %.0f times per 10ms chunk; only output needs storage", allocations)
	}
	t.Logf("stable mixer allocations per 10ms chunk: %.0f", allocations)
}

func TestParticipantAudioMixerSteadyInputAndPlayoutOnlyAllocateOutput(t *testing.T) {
	mixer, scope := testScopedAudioMixer()
	ids := []string{"a", "b", "c", "d"}
	mixer.Retain(scope, ids)
	pcm := constantPCM(FrameSamples, 0.125)
	for _, id := range ids {
		if !mixer.AddScoped(scope, id, pcm) {
			t.Fatal("warm-up packet rejected")
		}
	}
	chunks := FrameSamples / participantAudioMixChunkSamples
	allocs := testing.AllocsPerRun(100, func() {
		for _, id := range ids {
			if !mixer.AddScoped(scope, id, pcm) {
				t.Fatal("steady-state packet rejected")
			}
		}
		for range chunks {
			mixed, observed, ok := mixer.MixChunk()
			if !ok || observed != scope || len(mixed) != participantAudioMixChunkSamples ||
				mixed[0] != 0.5 || mixed[len(mixed)-1] != 0.5 {
				t.Fatal("steady-state mix lost samples or an authenticated participant")
			}
		}
	})
	if allocs > float64(chunks) {
		t.Fatalf("steady-state input and playout allocated %.0f times for %d output chunks", allocs, chunks)
	}
}

func TestParticipantAudioSinkFramerSteadyStateOnlyAllocatesSinkFrame(t *testing.T) {
	var framer participantAudioSinkFramer
	scope := groupAudioScope{rosterGeneration: 1}
	chunk := constantPCM(participantAudioMixChunkSamples, 0.25)
	framesPerPacket := FrameSamples / participantAudioMixChunkSamples
	allocs := testing.AllocsPerRun(100, func() {
		for n := 1; n <= framesPerPacket; n++ {
			frame, ready := framer.Push(scope, chunk)
			if ready != (n == framesPerPacket) || (ready && len(frame) != FrameSamples) {
				t.Fatal("the public sink frame size or completion boundary changed")
			}
		}
	})
	if allocs > 1 {
		t.Fatalf("steady-state sink framing allocated %.0f times for one sink frame", allocs)
	}
}

func TestParticipantAudioSinkFramerRetainsTailWithoutAliasingReturnedFrame(t *testing.T) {
	var framer participantAudioSinkFramer
	scope := groupAudioScope{rosterGeneration: 1}
	first := append(constantPCM(FrameSamples, 0.25), constantPCM(7, 0.5)...)
	frame, ready := framer.Push(scope, first)
	if !ready {
		t.Fatal("initial frame did not complete")
	}
	second, ready := framer.Push(scope, constantPCM(FrameSamples-7, 0.75))
	if !ready {
		t.Fatal("the retained tail did not combine with the second input")
	}
	for i, v := range second {
		want := float32(0.75)
		if i < 7 {
			want = 0.5
		}
		if v != want || frame[i] != 0.25 {
			t.Fatalf("wrong sample or aliased frame at %d", i)
		}
	}
}

func TestMixedSinkFramerDoesNotHoldPartialAudioAcrossSilence(t *testing.T) {
	scope := groupAudioScope{rosterGeneration: 1, keyTransaction: 1}
	var f participantAudioSinkFramer
	chunk := make([]float32, participantAudioMixChunkSamples)
	for i := range chunk {
		chunk[i] = 0.5
	}
	if _, ready := f.Push(scope, chunk); ready {
		t.Fatal("partial sample block produced an early frame")
	}
	for i := 1; i < FrameSamples/len(chunk); i++ {
		frame, ready := f.Push(scope, nil)
		if ready != (i == FrameSamples/len(chunk)-1) {
			t.Fatal("partial audio did not settle on the playout clock", i, ready)
		}
		for j, value := range frame {
			want := float32(0)
			if j < len(chunk) {
				want = 0.5
			}
			if value != want {
				t.Fatalf("sample %d was %v, expected %v", j, value, want)
			}
		}
	}
	if _, ready := f.Push(scope, nil); ready || len(f.pending) != 0 {
		t.Fatal("idle mixer generated extra silence")
	}
	for i := range chunk {
		chunk[i] = -0.5
	}
	for i := 0; i < FrameSamples/len(chunk); i++ {
		frame, ready := f.Push(scope, chunk)
		if ready != (i == FrameSamples/len(chunk)-1) {
			t.Fatal("resumed audio was not framed on its own timeline")
		}
		for _, value := range frame {
			if value != -0.5 {
				t.Fatal("old audio survived the silence interval")
			}
		}
	}
}
