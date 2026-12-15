package workeripc

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

var ErrGroupPublication = errors.New("MatrixRTC group publication epoch is no longer current")

const (
	groupQueue          = 24
	groupControlReserve = 8
	groupMediaBytes     = 16 << 20
	groupFrameBudget    = 500 * time.Millisecond
)

type GroupRouteResult uint8

const (
	GroupOpened GroupRouteResult = iota + 1
	GroupConsumed
	GroupDropped
	GroupRetired
)

// GroupPublisher is one already independently admitted ghost participant.
// It owns native audio/video pipelines and may only emit using the supplied
// exact epoch/role guard. Close awaits retirement before releasing membership.
type GroupPublisher interface {
	GhostIdentity() string
	HandleGroupFrame(context.Context, rtcwire.Message, func() bool) error
	Close() error
}

// AdmittedGroupPublications describes the output of Matrix-side proof and
// join, not a proposal from the gateway. Current must be a fast generation
// guard. This router never auto-admits a device or discovers group rosters.
type AdmittedGroupPublications struct {
	CallID         string
	Generation     uint64
	Bindings       []rtcwire.ParticipantBinding
	Publishers     map[string]GroupPublisher
	Current        func() bool
	continuity     func() bool
	opened         func()
	retainControls bool // authenticated profiled epochs retain only ordered logical state through a physical gap
}

type groupSourceID struct{ participant, device string }
type sourceVersion struct {
	binding      rtcwire.ParticipantBinding
	audio, video atomic.Uint64
	// The following observed provider controls are accessed only under
	// dispatch. They don't grant permission to create a Matrix member.
	micKnown, muted, cameraOff, screen bool
	roleRevision                       uint64

	lane *groupLane
}
type groupQueued struct {
	physical     *groupPublisherGeneration
	msg          rtcwire.Message
	source       *sourceVersion
	seq          uint64
	audio, media bool
	bytes        int64
	enqueued     time.Time
}
type groupGapKey struct {
	source *sourceVersion
	audio  bool
}
type groupLane struct {
	sink    *groupTransportPublisher
	input   chan groupQueued
	nextGap map[groupGapKey]bool // under router's dispatch lock
}

type GroupPublicationRouter struct {
	ctx          context.Context
	cancel       context.CancelFunc
	callID       string
	generation   uint64
	localCurrent func() bool
	opened       func()
	ready        rtcwire.Message
	phase        atomic.Uint32 // 0 not armed, 1 writing ready, 2 await open, 3 live, 4 retired
	dispatch     sync.Mutex
	sources      map[groupSourceID]*sourceVersion
	lanes        []*groupLane
	bytes        atomic.Int64
	workers      sync.WaitGroup
	errMu        sync.Mutex
	err          error
}

func NewGroupPublicationRouter(ctx context.Context, proposal rtcwire.Message, admitted AdmittedGroupPublications) (*GroupPublicationRouter, error) {
	if ctx == nil || ctx.Err() != nil || admitted.Current == nil || !admitted.Current() ||
		proposal.CallID != admitted.CallID || proposal.Generation != admitted.Generation ||
		len(admitted.Publishers) == 0 || len(admitted.Publishers) > 32 {
		return nil, ErrGroupPublication
	}
	ready := rtcwire.Message{Type: "matrix_participant_ready", Group: true, CallID: admitted.CallID,
		Generation: admitted.Generation, ParticipantBindings: append([]rtcwire.ParticipantBinding(nil), admitted.Bindings...)}
	if !rtcwire.MatchesParticipantReady(proposal, ready) {
		return nil, ErrGroupPublication
	}
	work, cancel := context.WithCancel(ctx)
	r := &GroupPublicationRouter{ctx: work, cancel: cancel, callID: admitted.CallID, generation: admitted.Generation,
		localCurrent: admitted.Current, opened: admitted.opened, ready: ready, sources: make(map[groupSourceID]*sourceVersion)}
	known := make(map[string]*groupLane)
	for _, b := range ready.ParticipantBindings {
		sink := admitted.Publishers[b.GhostMXID]
		if sink == nil || sink.GhostIdentity() != b.GhostMXID {
			cancel()
			return nil, ErrGroupPublication
		}
		lane := known[b.GhostMXID]
		if lane == nil {
			slot, ok := sink.(*groupTransportPublisher)
			if !ok {
				slot = newGroupTransportPublisher(sink)
			}
			lane = &groupLane{sink: slot, input: make(chan groupQueued, groupQueue), nextGap: make(map[groupGapKey]bool)}
			known[b.GhostMXID] = lane
			r.lanes = append(r.lanes, lane)
		}
		s := &sourceVersion{binding: b, lane: lane}
		key := groupSourceID{b.ParticipantID, b.Device}
		r.sources[key] = s
	}
	if len(known) != len(admitted.Publishers) {
		cancel()
		return nil, ErrGroupPublication
	}
	if admitted.retainControls {
		for ghost, lane := range known {
			journal := &groupControlJournal{state: retiredGroupControls{
				call: r.callID, ghost: ghost, generation: r.generation,
				sources: make(map[groupSourceID]groupPublisherControls),
			}}
			for id, source := range r.sources {
				if source.lane == lane {
					journal.state.sources[id] = groupPublisherControls{binding: source.binding}
				}
			}
			if !lane.sink.journal.CompareAndSwap(nil, journal) {
				cancel()
				return nil, ErrGroupPublication
			}
		}
	}
	for _, lane := range r.lanes {
		r.workers.Add(1)
		go r.run(lane)
	}
	r.workers.Add(1)
	go func() {
		defer r.workers.Done()
		tick := time.NewTicker(25 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-r.ctx.Done():
				return
			case <-tick.C:
				if !r.localCurrent() {
					r.stop(ErrGroupPublication)
					return
				}
			}
		}
	}()
	return r, nil
}

func (r *GroupPublicationRouter) stop(err error) {
	r.errMu.Lock()
	if r.err == nil && err != nil {
		r.err = err
	}
	r.errMu.Unlock()
	r.phase.Store(4)
	r.cancel()
}

func (r *GroupPublicationRouter) live() bool {
	return r.ctx.Err() == nil && r.phase.Load() == 3 && r.localCurrent()
}

// SendReady commits the exact ordered proposal to the existing independent
// gateway channel, once. No media are routable until an open barrier arrives.
func (r *GroupPublicationRouter) SendReady(ctx context.Context, peer *rtcwire.Peer) error {
	if r == nil || peer == nil || ctx == nil || ctx.Err() != nil || !r.phase.CompareAndSwap(0, 1) {
		return ErrGroupPublication
	}
	sent, e := peer.SendContextIfCurrent(ctx, r.ready, func() bool {
		return r.ctx.Err() == nil && r.phase.Load() == 1 && r.localCurrent()
	})
	if e != nil || !sent || !r.phase.CompareAndSwap(1, 2) {
		r.stop(errors.Join(ErrGroupPublication, e))
		return errors.Join(ErrGroupPublication, e)
	}
	return nil
}

func exactEpoch(m rtcwire.Message) bool {
	if m.State != 0 && m.State != 1 {
		return false
	}
	exact := rtcwire.ParticipantEpochFrame(m.CallID, m.Generation, m.State == 1)
	m.Version = exact.Version // the real reader already validated the wire version
	return reflect.DeepEqual(m, exact)
}

// Dispatch runs on the sole independent group-media IPC reader. It never
// waits for a publisher. Accepted byte slices transfer ownership to the lane.
func (r *GroupPublicationRouter) Dispatch(m rtcwire.Message) (GroupRouteResult, error) {
	if r == nil {
		return GroupRetired, ErrGroupPublication
	}
	r.dispatch.Lock()
	defer r.dispatch.Unlock()
	failed := func() (GroupRouteResult, error) {
		r.stop(ErrGroupPublication)
		return GroupRetired, ErrGroupPublication
	}
	if r.ctx.Err() != nil || !r.localCurrent() || m.CallID != r.callID || m.Generation != r.generation {
		return failed()
	}
	if m.Type == "whatsapp_participant_epoch" {
		if !exactEpoch(m) {
			return failed()
		}
		if m.State == 1 && r.phase.CompareAndSwap(2, 3) {
			// A locally sent READY is not an opened provider generation.
			// This hook performs only bounded local work under dispatch.
			if r.opened != nil {
				r.opened()
			}
			return GroupOpened, nil
		}
		if m.State == 0 && (r.phase.Load() == 2 || r.phase.Load() == 3) {
			r.stop(nil)
			return GroupRetired, nil
		}
		return failed()
	}
	if !r.live() {
		return failed()
	}
	q := groupQueued{msg: m, enqueued: time.Now()}
	switch m.Type {
	case "whatsapp_participant_state":
		if !rtcwire.ValidParticipantState(m) {
			return failed()
		}
		b := m.ParticipantBindings[0]
		q.source = r.sources[groupSourceID{b.ParticipantID, b.Device}]
		if q.source == nil || q.source.binding != b {
			return failed()
		}
		q.audio = m.State <= 2
		// Suppress in-flight media of the earlier role immediately, before
		// the control is processed by a busy publisher. Camera-off does
		// not stop a distinct currently authorized screen share.
		switch m.State {
		case 1, 2:
			next := m.State == 1
			if q.source.muted != next {
				q.source.audio.Add(1)
				q.source.lane.nextGap[groupGapKey{q.source, true}] = true
			}
			q.source.muted, q.source.micKnown = next, true
		case 3, 4:
			next := m.State == 3
			if q.source.cameraOff != next && !q.source.screen {
				q.source.video.Add(1)
				q.source.lane.nextGap[groupGapKey{q.source, false}] = true
			}
			q.source.cameraOff = next
		case 5, 6:
			screen := m.State == 5
			if m.Timestamp < q.source.roleRevision {
				return GroupDropped, nil
			}
			if m.Timestamp == q.source.roleRevision && screen != q.source.screen {
				return failed()
			}
			if m.Timestamp != q.source.roleRevision || screen != q.source.screen {
				q.source.video.Add(1)
				q.source.lane.nextGap[groupGapKey{q.source, false}] = true
			}
			q.source.roleRevision, q.source.screen = m.Timestamp, screen
		}
	case "whatsapp_participant_audio", "whatsapp_participant_video":
		if rtcwire.ValidateParticipantFrame(m) != nil {
			return failed()
		}
		src := *m.ParticipantSource
		q.source = r.sources[groupSourceID{src.ParticipantID, src.Device}]
		if q.source == nil {
			return failed()
		}
		q.msg.ParticipantSource = &src
		q.audio, q.media = m.Type == "whatsapp_participant_audio", true
		if q.audio && q.source.muted || !q.audio && (q.source.roleRevision == 0 ||
			src.RoleRevision != q.source.roleRevision || src.ScreenShare != q.source.screen ||
			!src.ScreenShare && q.source.cameraOff) {
			return GroupDropped, nil
		}
		q.bytes = int64(len(m.Data))
		if q.audio {
			q.seq = q.source.audio.Load()
		} else {
			q.seq = q.source.video.Load()
		}
	default:
		return failed()
	}
	lane := q.source.lane
	key := groupGapKey{q.source, q.audio}
	journal := lane.sink.journal.Load()
	if !q.media && journal != nil {
		src := q.source
		if !journal.record(groupSourceID{src.binding.ParticipantID, src.binding.Device}, groupPublisherControls{
			binding: src.binding, micKnown: src.micKnown, muted: src.muted,
			cameraOff: src.cameraOff, screen: src.screen, role: src.roleRevision,
		}) {
			return failed()
		}
	}
	q.physical = lane.sink.current.Load()
	if !q.physical.live() || !q.media && journal == nil && !q.physical.enqueueControl() {
		if !q.media {
			if journal != nil {
				return GroupConsumed, nil
			}
			return failed() // no durable ordered control state for this router
		}
		lane.nextGap[key] = true
		return GroupDropped, nil
	}
	if q.media {
		if len(lane.input) >= groupQueue-groupControlReserve {
			lane.nextGap[key] = true
			return GroupDropped, nil
		}
		if r.bytes.Add(q.bytes) > groupMediaBytes {
			r.bytes.Add(-q.bytes)
			lane.nextGap[key] = true
			return GroupDropped, nil
		}
		if lane.nextGap[key] {
			q.msg.ParticipantSource.Discontinuity = true
			delete(lane.nextGap, key)
		}
	}
	select {
	case lane.input <- q:
		return GroupConsumed, nil
	default:
		if q.media {
			r.bytes.Add(-q.bytes)
			lane.nextGap[key] = true
			return GroupDropped, nil
		}
		if journal == nil {
			q.physical.finishControl()
		}
		// Queue overflow on a still-live publisher cannot be replayed;
		// the snapshot is only used after that publisher is retired.
		return failed()
	}
}

func (r *GroupPublicationRouter) run(lane *groupLane) {
	defer r.workers.Done()
	defer func() {
		// Same lock as Dispatch so no newly accepted queue entry can
		// outlive this publisher's cleanup budget.
		r.dispatch.Lock()
		for n := len(lane.input); n > 0; n-- {
			q := <-lane.input
			if q.media {
				r.bytes.Add(-q.bytes)
			}
		}
		r.dispatch.Unlock()
		if e := lane.sink.Close(); e != nil {
			r.stop(e)
		}
	}()
	dropped := make(map[groupGapKey]bool)
	lastPhysical := make(map[groupGapKey]*groupPublisherGeneration)
	for r.ctx.Err() == nil {
		select {
		case <-r.ctx.Done():
			return
		case q := <-lane.input:
			if !r.live() {
				if q.media {
					r.bytes.Add(-q.bytes)
				}
				// An actor starts while the router awaits the open barrier,
				// but there cannot be any work queued in that state.
				if r.ctx.Err() == nil {
					r.stop(ErrGroupPublication)
				}
				return
			}
			key := groupGapKey{q.source, q.audio}
			// The codec can retain this guard until asynchronous output.
			// Don't retain the provider media buffer through that closure.
			s, version, queued, audio, media, physical := q.source, q.seq, q.enqueued, q.audio, q.media, q.physical
			isCurrent := func() bool {
				if !r.live() || lane.sink.current.Load() != physical || !physical.live() {
					return false
				}
				if !media {
					return true
				}
				if time.Since(queued) >= groupFrameBudget {
					return false
				}
				if audio {
					return version == s.audio.Load()
				}
				return version == s.video.Load()
			}
			archivedControl := func() bool {
				return !q.media && lane.sink.journal.Load() != nil &&
					(lane.sink.current.Load() != physical || !physical.live())
			}
			if !isCurrent() {
				if q.media {
					r.bytes.Add(-q.bytes)
					dropped[key] = true
				} else if !archivedControl() && r.ctx.Err() == nil {
					r.stop(ErrGroupPublication)
					return
				}
				continue
			}
			if q.media {
				previous := lastPhysical[key]
				if dropped[key] || previous != nil && previous != physical {
					q.msg.ParticipantSource.Discontinuity = true
					delete(dropped, key)
				}
				lastPhysical[key] = physical
			}
			e := physical.sink.HandleGroupFrame(r.ctx, q.msg, isCurrent)
			if !q.media && e == nil {
				if !isCurrent() {
					if archivedControl() {
						continue
					}
					if r.ctx.Err() == nil {
						r.stop(ErrGroupPublication)
					}
					return
				}
				// Settle after consuming this exact control. Suspension
				// can now begin without making a completed control fail.
				if lane.sink.journal.Load() == nil {
					physical.finishControl()
				}
			}
			if q.media {
				r.bytes.Add(-q.bytes)
				if !isCurrent() {
					dropped[key] = true
				}
			}
			if e != nil {
				if !isCurrent() && (q.media || archivedControl()) && r.ctx.Err() == nil {
					continue
				}
				if r.ctx.Err() == nil {
					r.stop(e)
				}
				return
			}
		}
	}
}

// Close retires the entire publication epoch before joining publisher lanes.
func (r *GroupPublicationRouter) Close() error {
	if r == nil {
		return nil
	}
	r.stop(nil)
	r.workers.Wait()
	r.errMu.Lock()
	defer r.errMu.Unlock()
	return r.err
}
