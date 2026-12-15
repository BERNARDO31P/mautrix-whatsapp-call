package meowcaller

import (
	"slices"
	"sync"
)

const (
	participantAudioMixChunkSamples     = SampleRate / 100
	participantAudioMixerPrefillSamples = 2 * FrameSamples
	participantAudioMixerMaxSamples     = 4 * FrameSamples
)

type participantAudioMixQueue struct {
	pending []float32
	head    int
	started bool
}

func (q *participantAudioMixQueue) samples() []float32 {
	return q.pending[q.head:]
}

func (q *participantAudioMixQueue) consume(samples int) {
	q.head += samples
	if q.head == len(q.pending) {
		q.head = 0
		q.pending = q.pending[:0]
	}
}

func (q *participantAudioMixQueue) push(pcm []float32) {
	if len(pcm) >= participantAudioMixerMaxSamples {
		pcm = pcm[len(pcm)-participantAudioMixerMaxSamples:]
		q.consume(len(q.samples()))
	} else if overflow := len(q.samples()) + len(pcm) - participantAudioMixerMaxSamples; overflow > 0 {
		q.consume(overflow)
	}
	// Decoding delivers 60 ms packets while the mixer drains 10 ms at a
	// time. Keep the original backing store and compact only when the tail
	// cannot fit a packet; reslicing the head burns capacity every cycle.
	if len(pcm) > cap(q.pending)-len(q.pending) {
		q.pending = q.pending[:copy(q.pending, q.samples())]
		q.head = 0
		if required := len(q.pending) + len(pcm); required > cap(q.pending) {
			grown := make([]float32, len(q.pending),
				min(participantAudioMixerMaxSamples, max(required, 2*cap(q.pending))))
			copy(grown, q.pending)
			q.pending = grown
		}
	}
	q.pending = append(q.pending, pcm...)
}

// groupAudioScope represents a local roster revision and installed raw key
// transaction, including authenticated group bootstrap media before a raw key.
type groupAudioScope struct {
	rosterGeneration uint64
	keyTransaction   uint32
}

type participantAudioMixer struct {
	mu             sync.Mutex
	streams        map[string]*participantAudioMixQueue
	participantIDs []string // sorted; mutated only on topology changes
	allowed        map[string]struct{}
	rosterApplied  bool
	scope          groupAudioScope
}

type participantAudioSinkFramer struct {
	pending []float32
	scope   groupAudioScope
}

func newParticipantAudioMixer() *participantAudioMixer {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L29-L38
	// Live validation requires playout from all connected remote participants.
	return &participantAudioMixer{
		streams: make(map[string]*participantAudioMixQueue),
		allowed: make(map[string]struct{}),
	}
}

func shouldStartParticipantMixing(activeParticipantIDs []string) bool {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ca4ba64503efeb86c337ee37cb00c4da540c632c/datasheets/group-media-receive.md#L24-L35
	return len(activeParticipantIDs) > 1
}

// Commit provider ownership before accepting samples from another scope.
// No mixer lock is retained across a sink or other external operation.
func (m *participantAudioMixer) ReconcileScope(scope groupAudioScope) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if scope != m.scope {
		m.scope = scope
		clear(m.streams)
		clear(m.participantIDs)
		m.participantIDs = m.participantIDs[:0]
		clear(m.allowed)
		m.rosterApplied = false
	}
}

func (m *participantAudioMixer) Current(scope groupAudioScope) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return scope.rosterGeneration != 0 && scope == m.scope
}

func (m *participantAudioMixer) AddScoped(scope groupAudioScope, participantID string, pcm []float32) bool {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L31-L37
	// Live validation requires playout from all connected remote participants.
	if scope.rosterGeneration == 0 || participantID == "" || len(pcm) == 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if scope != m.scope {
		return false
	}
	if m.rosterApplied {
		if _, ok := m.allowed[participantID]; !ok {
			return false
		}
	}
	queue := m.streams[participantID]
	if queue == nil {
		queue = &participantAudioMixQueue{}
		m.streams[participantID] = queue
		i, _ := slices.BinarySearch(m.participantIDs, participantID)
		m.participantIDs = slices.Insert(m.participantIDs, i, participantID)
	}
	queue.push(pcm)
	return true
}

func (m *participantAudioMixer) Retain(scope groupAudioScope, participantIDs []string) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L35-L37
	// Live validation requires confirming that departed participants cease contributing to playout.
	allowed := make(map[string]struct{}, len(participantIDs))
	for _, participantID := range participantIDs {
		if participantID != "" {
			allowed[participantID] = struct{}{}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if scope.rosterGeneration == 0 || scope != m.scope {
		return
	}
	m.allowed = allowed
	m.rosterApplied = true
	kept := m.participantIDs[:0]
	for _, participantID := range m.participantIDs {
		if _, ok := allowed[participantID]; !ok {
			delete(m.streams, participantID)
		} else {
			kept = append(kept, participantID)
		}
	}
	clear(m.participantIDs[len(kept):])
	m.participantIDs = kept
}

func (m *participantAudioMixer) MixChunk() ([]float32, groupAudioScope, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L31-L38
	// Live validation requires simultaneous speakers without extending playout duration.
	m.mu.Lock()
	defer m.mu.Unlock()

	var mixed []float32
	for _, participantID := range m.participantIDs {
		queue := m.streams[participantID]
		pending := queue.samples()
		if !queue.started {
			if len(pending) < participantAudioMixerPrefillSamples {
				continue
			}
			queue.started = true
		}
		if len(pending) < participantAudioMixChunkSamples {
			queue.started = false
			continue
		}
		if mixed == nil {
			mixed = make([]float32, participantAudioMixChunkSamples)
		}
		for i := range mixed {
			mixed[i] += pending[i]
		}
		queue.consume(participantAudioMixChunkSamples)
	}
	if mixed == nil {
		return nil, m.scope, false
	}
	for i, sample := range mixed {
		if sample > 1 {
			mixed[i] = 1
		} else if sample < -1 {
			mixed[i] = -1
		}
	}
	return mixed, m.scope, true
}

func (f *participantAudioSinkFramer) Push(scope groupAudioScope, chunk []float32) ([]float32, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/fabad4acce2147da4e40c1e8c6a1643053ae8c59/datasheets/group-audio-mixer.md#L20-L26
	// Live validation requires mixed playout to reach AudioSink in 960-sample frames.
	if scope != f.scope {
		f.scope = scope
		f.pending = f.pending[:0]
	}
	if len(chunk) == 0 {
		if len(f.pending) == 0 {
			return nil, false // Avoid emitting endless silent frames.
		}
		// One playout clock interval elapsed. Complete a partial sink
		// frame with timed silence instead of holding samples for a
		// later talkspurt in the same roster and key generation.
		var silence [participantAudioMixChunkSamples]float32
		f.pending = append(f.pending, silence[:]...)
	} else {
		f.pending = append(f.pending, chunk...)
	}
	if len(f.pending) < FrameSamples {
		return nil, false
	}
	frame := append([]float32(nil), f.pending[:FrameSamples]...)
	// Keep the staging capacity after delivery; the sink owns the copied
	// frame. An atypical oversized push can leave part of the next frame.
	f.pending = f.pending[:copy(f.pending, f.pending[FrameSamples:])]
	return frame, true
}
