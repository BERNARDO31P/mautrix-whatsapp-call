package workeripc

import (
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"sync"
)

// groupPublisherControls deliberately excludes media, codec state, and SSRCs.
type groupPublisherControls struct {
	binding                            rtcwire.ParticipantBinding
	micKnown, muted, cameraOff, screen bool
	role                               uint64
}

type retiredGroupControls struct {
	call, ghost string
	generation  uint64
	sources     map[groupSourceID]groupPublisherControls
}

// groupControlJournal is bounded by the exact authorized roster. The router
// records applied provider state, not packets or a queue of commands. The
// only lock crossing publication replacement protects copying that state:
// there are never SFU, codec or IPC calls under the journal lock.
type groupControlJournal struct {
	mu    sync.Mutex
	state retiredGroupControls
}

func (j *groupControlJournal) record(id groupSourceID, controls groupPublisherControls) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	base, ok := j.state.sources[id]
	if !ok || base.binding != controls.binding {
		return false
	}
	j.state.sources[id] = controls
	return true
}

func (g *groupTransportPublisher) restoreJournal(gap *groupPublisherGeneration, sink *ghostPublisher, admitted, usable func() bool) error {
	j := g.journal.Load()
	if j == nil {
		return ErrGroupPublication
	}
	j.mu.Lock()
	err := sink.restoreControlsQuiet(j.state)
	if err == nil && !g.restoreGuarded(gap, sink, admitted, usable) {
		err = ErrGroupPublication
	}
	j.mu.Unlock()
	if err != nil {
		return err
	}
	// Muted placeholder publication may touch the SFU; keep it outside the
	// journal. Incoming controls can update state first and remain ordered.
	return sink.materializeMutedState()
}

// retiredControls requires full retirement, which joins all old output.
// The router must separately guarantee that no controls were lost at cutover.
func (g *ghostPublisher) retiredControls() (retiredGroupControls, error) {
	if !g.closed.Load() || g.Close() != nil {
		return retiredGroupControls{}, ErrGroupPublication
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	out := retiredGroupControls{call: g.cfg.CallID, ghost: g.cfg.Ghost, generation: g.cfg.Generation,
		sources: make(map[groupSourceID]groupPublisherControls, len(g.source))}
	for id, source := range g.source {
		out.sources[id] = groupPublisherControls{binding: source.binding, micKnown: source.micKnown,
			muted: source.muted, cameraOff: source.cameraOff, screen: source.screen, role: source.role}
	}
	return out, nil
}

// restoreControls is called on an unexposed replacement, never an active
// publisher. Exact ordered state can be retained; no H.264 history or selected
// mic/camera is carried over. A muted placeholder is recreated under the new
// publisher's key/room proof only if all the physical sources were muted.
func (g *ghostPublisher) restoreControls(state retiredGroupControls) error {
	if err := g.restoreControlsQuiet(state); err != nil {
		return err
	}
	return g.materializeMutedState()
}

func (g *ghostPublisher) restoreControlsQuiet(state retiredGroupControls) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.live() || state.call != g.cfg.CallID || state.ghost != g.cfg.Ghost || state.generation != g.cfg.Generation ||
		len(state.sources) != len(g.source) || g.microphone != nil || g.camera != nil || g.mutedTrack != nil {
		return ErrGroupPublication
	}
	for id, source := range g.source {
		saved, ok := state.sources[id]
		if !ok || saved.binding != source.binding || source.micKnown || source.muted ||
			source.cameraOff || source.screen || source.role != 0 || source.headerSSRC != 0 {
			return ErrGroupPublication
		}
	}
	for id, source := range g.source {
		saved := state.sources[id]
		source.micKnown, source.muted, source.cameraOff = saved.micKnown, saved.muted, saved.cameraOff
		source.screen, source.role = saved.screen, saved.role
	}
	return nil
}

func (g *ghostPublisher) materializeMutedState() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.live() {
		return ErrGroupPublication
	}
	for _, source := range g.source {
		if source.micKnown && source.muted {
			return g.state(source, 1, 0)
		}
	}
	return nil
}
