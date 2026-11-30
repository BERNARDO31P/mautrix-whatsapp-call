package connector

import (
	"sync"
	"time"
)

const contactPresenceRequestTimeout = 8 * time.Second
const contactPresenceRequestSpacing = 10 * time.Second

// A single foreground observation window per linked account. No history is
// retained or shared with another login, and no implicit online announcement
// is made to obtain a contact's presence.
type liveContactPresenceRequest struct {
	peer    string
	scope   contactPresenceScope
	epoch   uint64
	started time.Time
	changed chan struct{}
	closed  chan struct{}
	latest  *contactPresenceObservation
}

type liveContactPresence struct {
	mu       sync.Mutex
	active   *liveContactPresenceRequest
	next     time.Time
	revision uint64
}

func (p *liveContactPresence) policyRevision() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.revision
}

func (p *liveContactPresence) begin(peer string, scope contactPresenceScope, epoch, revision uint64, now time.Time) *liveContactPresenceRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	if revision != p.revision || peer == "" || !scope.valid() || now.IsZero() || p.active != nil || now.Before(p.next) {
		return nil
	}
	r := &liveContactPresenceRequest{peer: peer, scope: scope, epoch: epoch, started: now, changed: make(chan struct{}, 1), closed: make(chan struct{})}
	p.active = r
	p.next = now.Add(contactPresenceRequestSpacing)
	return r
}

func (p *liveContactPresence) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.revision++
	if p.active != nil {
		close(p.active.closed)
		p.active.latest = nil
		p.active = nil
	}
}

func (p *liveContactPresence) finish(r *liveContactPresenceRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.active == r && r != nil {
		close(r.closed)
		r.latest = nil
		p.active = nil
	}
}

// Expiry is terminal even if a caller subsequently supplies an earlier time.
// Close the request and discard its private observation under the same lock.
func (p *liveContactPresence) expireLocked(now time.Time) bool {
	if p.active == nil || now.Before(p.active.started.Add(contactPresenceRequestTimeout)) {
		return false
	}
	close(p.active.closed)
	p.active.latest = nil
	p.active = nil
	return true
}

func (p *liveContactPresence) observe(peer string, epoch uint64, online bool, lastSeen, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked(now)
	r := p.active
	if r == nil || r.epoch != epoch || r.peer != peer || now.Before(r.started) || !now.Before(r.started.Add(contactPresenceRequestTimeout)) || (r.latest != nil && now.Before(r.latest.observed)) {
		return
	}
	if _, ok := contactLastSeenAgeMillis(lastSeen, now); online || !ok {
		lastSeen = time.Time{}
	}
	r.latest = &contactPresenceObservation{online: online, lastSeen: lastSeen, observed: now}
	select {
	case r.changed <- struct{}{}:
	default:
	}
}

func (p *liveContactPresence) project(r *liveContactPresenceRequest, scope contactPresenceScope, epoch uint64, now time.Time) *scopedMatrixPresenceEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked(now)
	if r == nil || p.active != r || r.epoch != epoch || r.latest == nil || r.scope != scope || now.Before(r.latest.observed) || !now.Before(r.started.Add(contactPresenceRequestTimeout)) {
		return nil
	}
	content := scopedMatrixPresenceContent{Presence: "offline"}
	if r.latest.online {
		content.Presence = "online"
	} else if age, ok := contactLastSeenAgeMillis(r.latest.lastSeen, now); ok {
		content.LastActiveAgo = &age
	} else {
		// Once the age cannot be represented, it must not reappear on rollback.
		r.latest.lastSeen = time.Time{}
	}
	return &scopedMatrixPresenceEvent{Type: "m.presence", Sender: scope.ghost, Content: content}
}
