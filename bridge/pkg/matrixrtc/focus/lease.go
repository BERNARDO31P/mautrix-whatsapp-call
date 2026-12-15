package focus

import (
	"context"
	"errors"
	"math"
	"sync"
)

var (
	ErrAbandonedToken = errors.New("abandoned MatrixRTC token exchange")
	ErrTokenBusy      = errors.New("a token exchange is already running for this installation")
)

type Flow uint8

const (
	LegacyOpenID Flow = iota + 1
	MSC4195
)

// Target is a chosen publication transport. Acquiring a token never switches
// Flow or infers a different participant identity if an endpoint fails.
type Target struct {
	Flow       Flow
	URL        string
	ServerName string
}

func (t Target) valid(policy LocalPolicy) bool {
	switch t.Flow {
	case LegacyOpenID:
		return t.ServerName == "" && policy.AllowsJWTService(t.URL)
	case MSC4195:
		return policy.AllowsAdvertisedSFU(t.ServerName, t.URL)
	default:
		return false
	}
}

type Owner struct {
	User, Device, Room, Slot, Member string
}

func (o Owner) valid() bool {
	return validUser(o.User) && validSegment(o.Device) && validRoom(o.Room) && validSegment(o.Slot) && validSegment(o.Member)
}

type Ticket struct {
	from   *TokenLease
	number uint64
}

type TokenLease struct {
	mu      sync.Mutex
	owner   Owner
	policy  LocalPolicy
	target  Target
	current uint64
	running uint64
	closed  bool
	token   *SFUToken
}

func NewTokenLease(owner Owner, policy LocalPolicy) (*TokenLease, error) {
	if !owner.valid() || policy.serverName == "" {
		return nil, errors.New("MatrixRTC token ownership is not configured")
	}
	return &TokenLease{owner: owner, policy: policy}, nil
}

// Begin issues a generation for the next installation. The lease is for
// exactly one participation: retargeting cannot change the membership or mix
// an already-negotiated legacy identity with an MSC4195 identity.
func (l *TokenLease) Begin(owner Owner, target Target) (Ticket, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.current == math.MaxUint64 {
		return Ticket{}, ErrAbandonedToken
	}
	if owner != l.owner || !target.valid(l.policy) || l.current != 0 && l.target.Flow != target.Flow {
		return Ticket{}, errors.New("MatrixRTC token takeover is not authorized for this participation")
	}
	if l.target != target {
		l.token = nil
	}
	l.target = target
	l.current++
	return Ticket{l, l.current}, nil
}

func (l *TokenLease) matches(ticket Ticket) bool {
	return !l.closed && ticket.from == l && ticket.number != 0 && ticket.number == l.current
}

// Fetch uses the exact ownership and target captured by Begin. It does not
// hold the lease during network I/O. Closing/replacing the installation
// invalidates in-flight results even if the remote connector ignores context.
func (l *TokenLease) Fetch(ctx context.Context, ticket Ticket, fresh bool, a *Authorization, features Features) (SFUToken, error) {
	if a == nil || a.local != l.policy {
		return SFUToken{}, errors.New("MatrixRTC token request uses a different deployment policy")
	}
	return l.fetch(ctx, ticket, fresh, func(ctx context.Context, owner Owner, target Target) (SFUToken, error) {
		if target.Flow == LegacyOpenID {
			return a.LegacyToken(ctx, target.URL, owner.User, owner.Room, owner.Device)
		}
		p := Participation{URL: target.URL, RoomID: owner.Room, SlotID: owner.Slot, MemberID: owner.Member}
		return a.HomeserverToken(ctx, features, target.ServerName, p)
	})
}

func (l *TokenLease) fetch(ctx context.Context, ticket Ticket, fresh bool, acquire func(context.Context, Owner, Target) (SFUToken, error)) (SFUToken, error) {
	if err := ctx.Err(); err != nil {
		return SFUToken{}, err
	}
	l.mu.Lock()
	if !l.matches(ticket) {
		l.mu.Unlock()
		return SFUToken{}, ErrAbandonedToken
	}
	if l.running == ticket.number {
		l.mu.Unlock()
		return SFUToken{}, ErrTokenBusy
	}
	if !fresh && l.token != nil {
		token := *l.token
		l.mu.Unlock()
		return token, nil
	}
	l.running = ticket.number
	if fresh {
		l.token = nil
	}
	owner, target := l.owner, l.target
	l.mu.Unlock()

	result, err := acquire(ctx, owner, target)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running == ticket.number {
		l.running = 0
	}
	if !l.matches(ticket) {
		return SFUToken{}, ErrAbandonedToken
	}
	if ctx.Err() != nil {
		return SFUToken{}, ctx.Err()
	}
	if err != nil {
		return SFUToken{}, err
	}
	if !l.policy.AllowsReturnedSFU(result.URL) || !validSecret(result.JWT) {
		return SFUToken{}, errors.New("MatrixRTC token result is not authorized")
	}
	l.token = &result
	return result, nil
}

// Commit executes only local, bounded installation bookkeeping under the same
// lock that retires the ticket. Do not call out to HTTP, WebRTC, or the lease
// from install. A successful Fetch alone is not permission to attach a room.
func (l *TokenLease) Commit(ticket Ticket, install func()) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.matches(ticket) || l.running == ticket.number || l.token == nil {
		return ErrAbandonedToken
	}
	install()
	return nil
}

func (l *TokenLease) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	l.token = nil
}

// JoinPermit pins the exact token generation being installed as a room.
// Token looks only at the still-current generation and never refreshes it.
type JoinPermit struct {
	from   *TokenLease
	ticket Ticket
	token  SFUToken
	owner  Owner
	target Target
}

func (l *TokenLease) RoomPermit(ticket Ticket) (JoinPermit, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.matches(ticket) || l.running == ticket.number || l.token == nil {
		return JoinPermit{}, ErrAbandonedToken
	}
	return JoinPermit{from: l, ticket: ticket, token: *l.token, owner: l.owner, target: l.target}, nil
}

func (p JoinPermit) Credentials() (SFUToken, Owner, Flow, error) {
	if p.from == nil {
		return SFUToken{}, Owner{}, 0, ErrAbandonedToken
	}
	p.from.mu.Lock()
	defer p.from.mu.Unlock()
	if !p.from.matches(p.ticket) || p.from.running == p.ticket.number || p.from.token == nil || *p.from.token != p.token {
		return SFUToken{}, Owner{}, 0, ErrAbandonedToken
	}
	return p.token, p.owner, p.target.Flow, nil
}

func (p JoinPermit) Current() bool {
	_, _, _, err := p.Credentials()
	return err == nil
}

// Replaces verifies a newly acquired lease for the same SFU and exact
// Matrix participation. It never treats a refreshed or cached generation of
// the old lease as an independent re-authorization.
func (p JoinPermit) Replaces(prior JoinPermit) bool {
	return p.from != nil && prior.from != nil && p.from != prior.from &&
		p.owner == prior.owner && p.target == prior.target &&
		p.token.URL == prior.token.URL && prior.Current() && p.Current()
}

func (JoinPermit) String() string   { return "JoinPermit(redacted)" }
func (JoinPermit) GoString() string { return "JoinPermit(redacted)" }
