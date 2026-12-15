package meowcaller

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/types"
)

const (
	videoPLIInterval = 300 * time.Millisecond
	// A silent receiver gets at most three attempts for a recovery signal.
	// A newly authenticated packet can extend an outstanding assembly recovery.
	videoFeedbackWindow     = 3 * videoPLIInterval
	maxVideoFeedbackTargets = 64
)

var errVideoFeedbackRetired = errors.New("meowcaller: video feedback target retired")

// Scope is captured at RTP authentication and carries neither payload nor keys.
// Roster revision also fences same-transaction roster completion.
type videoFeedbackScope struct {
	receiver                          *participantAudioReceiver
	ssrc                              uint32
	relayGeneration, rosterGeneration uint64
	epoch                             ParticipantMediaEpoch
	group                             bool
	sender, device                    types.JID
	pid                               uint32
	hasPID                            bool
	cameraRevision                    uint64
	role                              GroupVideoRole
}

type videoFeedbackHandle struct {
	ssrc   uint32
	serial uint64
}

type videoFeedbackTicket struct {
	handle                               videoFeedbackHandle
	scope                                videoFeedbackScope
	seen, next, lossUntil, explicitUntil time.Time
	explicitRevision                     uint64
}

// One worker per media loop; callers only publish recovery work. Idle
// receivers use no timers, and retaining a request closure does not reserve a
// slot after its authenticated scope is replaced.
type videoFeedbackQueue struct {
	mu      sync.Mutex
	targets map[uint32]*videoFeedbackTicket
	wake    chan struct{}
	serial  uint64
	closed  bool
}

func newVideoFeedbackQueue() *videoFeedbackQueue {
	return &videoFeedbackQueue{targets: make(map[uint32]*videoFeedbackTicket), wake: make(chan struct{}, 1)}
}

func (q *videoFeedbackQueue) notify() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (t *videoFeedbackTicket) pending(now time.Time) bool {
	return now.Before(t.lossUntil) || now.Before(t.explicitUntil)
}

func (q *videoFeedbackQueue) bind(scope videoFeedbackScope, now time.Time) *videoFeedbackTicket {
	if scope.receiver == nil || scope.receiver.videoSSRC != scope.ssrc || (scope.group && (!scope.epoch.Valid || !scope.hasPID || scope.role.Revision == 0)) {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	previous := q.targets[scope.ssrc]
	if previous != nil && previous.scope == scope {
		return previous
	}
	if previous == nil && len(q.targets) >= maxVideoFeedbackTargets {
		// Do not evict outstanding recovery work for a new source. Among
		// quiet sources, evict the least recently observed one.
		var oldest *videoFeedbackTicket
		for _, candidate := range q.targets {
			if !candidate.pending(now) && (oldest == nil || candidate.seen.Before(oldest.seen)) {
				oldest = candidate
			}
		}
		if oldest == nil {
			return nil
		}
		delete(q.targets, oldest.scope.ssrc)
	}
	q.serial++
	ticket := &videoFeedbackTicket{handle: videoFeedbackHandle{ssrc: scope.ssrc, serial: q.serial}, scope: scope, seen: now}
	if previous != nil && previous.scope.relayGeneration == scope.relayGeneration {
		ticket.next = previous.next
	}
	q.targets[scope.ssrc] = ticket
	if previous != nil {
		q.notify()
	}
	return ticket
}

func (q *videoFeedbackQueue) retire(ticket *videoFeedbackTicket) {
	if ticket == nil {
		return
	}
	q.mu.Lock()
	if q.targets[ticket.scope.ssrc] == ticket {
		delete(q.targets, ticket.scope.ssrc)
		q.notify()
	}
	q.mu.Unlock()
}

// Observe only authenticated packet work. A complete, accepted IDR stops
// assembler-driven retries, without consuming a distinct downstream request.
func (q *videoFeedbackQueue) observe(ticket *videoFeedbackTicket, needsKeyframe bool, now time.Time) {
	if ticket == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.targets[ticket.scope.ssrc] != ticket {
		return
	}
	ticket.seen = now
	pending := now.Before(ticket.lossUntil)
	if needsKeyframe {
		ticket.lossUntil = now.Add(videoFeedbackWindow)
	} else {
		ticket.lossUntil = time.Time{}
	}
	if pending != needsKeyframe {
		q.notify()
	}
}

func (q *videoFeedbackQueue) request(handle videoFeedbackHandle, now time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if ticket := q.targets[handle.ssrc]; ticket != nil && ticket.handle == handle {
		ticket.explicitRevision++
		ticket.explicitUntil = now.Add(videoFeedbackWindow)
		q.notify()
	}
}

func (q *videoFeedbackQueue) claim(now time.Time) (*videoFeedbackTicket, uint64, time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var eligible *videoFeedbackTicket
	for _, ticket := range q.targets {
		// No need to arm a timer that would fire after this request has
		// expired. A later packet or downstream request will wake us.
		next := ticket.next
		if next.Before(now) {
			next = now
		}
		if !ticket.pending(next) {
			continue
		}
		if eligible == nil || ticket.next.Before(eligible.next) {
			eligible = ticket
		}
	}
	if eligible == nil {
		return nil, 0, time.Time{}
	}
	if now.Before(eligible.next) {
		return nil, 0, eligible.next
	}
	eligible.next = now.Add(videoPLIInterval)
	return eligible, eligible.explicitRevision, time.Time{}
}

func (q *videoFeedbackQueue) complete(ticket *videoFeedbackTicket, explicitRevision uint64, err error) {
	if errors.Is(err, errVideoFeedbackRetired) || errors.Is(err, errRelayGenerationChanged) {
		q.retire(ticket)
		return
	}
	if err != nil {
		return // Preserve both requests until the bounded window expires.
	}
	q.mu.Lock()
	if q.targets[ticket.scope.ssrc] == ticket && ticket.explicitRevision == explicitRevision {
		ticket.explicitUntil = time.Time{}
	}
	q.mu.Unlock()
}

func (q *videoFeedbackQueue) run(ctx context.Context, send func(videoFeedbackScope) error) {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	defer func() {
		q.mu.Lock()
		q.closed = true
		clear(q.targets)
		q.mu.Unlock()
	}()
	for ctx.Err() == nil {
		ticket, revision, next := q.claim(time.Now())
		if ticket != nil {
			// Do not send after cancellation, even when the wake and stop
			// became ready at the same time.
			if ctx.Err() == nil {
				q.complete(ticket, revision, send(ticket.scope))
			}
			continue
		}
		var due <-chan time.Time
		if !next.IsZero() {
			timer.Reset(time.Until(next))
			due = timer.C
		}
		select {
		case <-ctx.Done():
			return
		case <-q.wake:
			timer.Stop()
		case <-due:
		}
	}
}

// The lock order is the same as group-key installation: engine, registry,
// then call state. Hold the fences through the bounded local SCTP enqueue, not
// through delivery. The live Pion association uses nonblocking writes and
// the relay link separately rejects an old allocation generation.
func (e *engine) sendVideoFeedback(ctx context.Context, call *Call, owner *engineCall, receivers *participantReceiveRegistry,
	relay *relayLink, sender *mediaSrtcpSender, scope videoFeedbackScope,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if current := e.mediaCallLocked(call.ID(), call); current == nil || current != owner ||
		current.groupReceivers != receivers || current.group != scope.group || ctx.Err() != nil {
		return errVideoFeedbackRetired
	}
	receivers.mu.RLock()
	defer receivers.mu.RUnlock()
	if scope.receiver == nil || receivers.retired || receivers.rosterGeneration != scope.rosterGeneration ||
		receivers.byVideoSSRC[scope.ssrc] != scope.receiver || receivers.participantMediaEpochLocked() != scope.epoch {
		return errVideoFeedbackRetired
	}
	call.mu.Lock()
	defer call.mu.Unlock()
	if call.phase == CallPhaseEnded || (!scope.group &&
		(call.directCameraRevision != scope.cameraRevision || call.directCameraStoppedLocked())) ||
		(scope.group && (!scope.epoch.Valid || scope.role.Revision == 0 ||
			call.videoRoleLocked(scope.epoch, scope.sender, scope.device, scope.pid, scope.hasPID) != scope.role)) {
		return errVideoFeedbackRetired
	}
	return relay.enqueueVideoFeedback(scope.relayGeneration, func() ([]byte, error) {
		if ctx.Err() != nil {
			return nil, errVideoFeedbackRetired
		}
		return sender.pictureLossIndication(scope.ssrc)
	})
}
