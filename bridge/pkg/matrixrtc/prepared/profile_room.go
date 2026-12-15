//go:build goolm

package prepared

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/id"
)

// ProfileStickyRoom owns one enrolled device's exact room-local publication
// and Megolm grant. It does not reserve an MSC slot, authorize a group
// roster or connect a focus itself. Use the same device's independently
// validated room membership and authorized peers to construct it.
type ProfileStickyRoom struct {
	Member  *StickyMembership
	profile *GoDeviceProfile
	grant   *MegolmRoomGrant
	mu      sync.Mutex
	settled bool
}

// PrepareStickyRoom binds the profile's durable account to the existing
// encrypted membership protocol without keeping a stale SDK machine open
// across independent Olm inbox transactions. The returned handle owns
// cleanup, including partial publication attempts. It has not joined yet.
func (p *GoDeviceProfile) PrepareStickyRoom(ctx context.Context, state crypto.StateStore, scope StickyScope, recipients RoomRecipients) (*ProfileStickyRoom, error) {
	if !p.Live() || ctx == nil || ctx.Err() != nil || state == nil || scope.Owner.Room != string(recipients.Room) ||
		scope.Owner.User != p.pin.User || scope.Owner.Device != p.pin.Device || scope.JoinCurrent == nil || scope.CleanupCurrent == nil ||
		recipients.Current == nil || !scope.JoinCurrent() || !scope.CleanupCurrent() {
		return nil, ErrStickyPublicationUnsettled
	}
	operator := func(task context.Context, work func(context.Context, *crypto.OlmMachine) error) error {
		return p.WithOlm(task, state, work)
	}
	p.addOwnRoomBackup(&recipients)
	r := &ProfileStickyRoom{profile: p}
	if recipients.CleanupCurrent == nil {
		recipients.CleanupCurrent = scope.CleanupCurrent
	}
	e := operator(ctx, func(work context.Context, machine *crypto.OlmMachine) error {
		var e error
		r.grant, e = PrepareMegolmRoom(work, machine, p.auth, profileLease(p.Live), p.pin, recipients)
		if e != nil {
			return e
		}
		r.grant.useMachine = operator
		r.grant.machine = nil
		scope.ConfirmedMegolmSession = func() id.SessionID { return r.grant.ExpectedSession(false) }
		scope.CleanupMegolmSession = func() id.SessionID { return r.grant.ExpectedSession(true) }
		r.Member, e = NewStickyMembership(work, machine, p.auth, profileLease(p.Live), p.pin, scope)
		if e != nil {
			return e
		}
		r.Member.useMachine = operator
		r.Member.machine = nil
		return nil
	})
	if e != nil {
		if r.grant != nil {
			return r, e
		}
		return nil, e
	}
	return r, nil
}

// ReplaceAudienceAndRefresh rekeys signalling for the same live sticky
// member, after a separately authorized change in the recipient set. The
// member mutex excludes all competing publish/withdraw operations; its
// grant pointer is only accessed by those operations or under the room lock.
// The source media has to be stopped by the caller before this operation.
func (r *ProfileStickyRoom) ReplaceAudienceAndRefresh(ctx context.Context, p *GoDeviceProfile, recipients RoomRecipients) error {
	_, err := r.replaceAudienceAndRefresh(ctx, p, recipients)
	return err
}

func (r *ProfileStickyRoom) replaceAudienceAndRefresh(ctx context.Context, p *GoDeviceProfile, recipients RoomRecipients) (*LocalStickyReplacement, error) {
	if r == nil || ctx == nil || ctx.Err() != nil || p == nil || !p.Live() {
		return nil, ErrRoomKeyGrant
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.settled || r.grant == nil || r.Member == nil || r.profile != p || r.grant.owner != p.pin || recipients.Room != r.grant.room ||
		recipients.Current == nil || !recipients.Current() {
		return nil, ErrRoomKeyGrant
	}
	m := r.Member
	m.op.Lock()
	defer m.op.Unlock()
	// Extended cryptographic authority is never inferred from a missing
	// heartbeat, a superseded profile, or an ambiguous join.
	if !m.active || m.left || m.uncertain || !time.Now().Before(m.expires) || !m.scope.JoinCurrent() ||
		r.grant.ExpectedSession(true) == "" || !m.scope.CleanupCurrent() {
		return nil, ErrRoomKeyGrant
	}
	old := r.grant
	// Retirement remains authorized by the original exact owner.
	recipients.CleanupCurrent = m.scope.CleanupCurrent
	p.addOwnRoomBackup(&recipients)
	e := old.withMachine(ctx, func(work context.Context, machine *crypto.OlmMachine) error {
		next, e := prepareMegolmRoom(work, machine, p.auth, profileLease(p.Live), p.pin, recipients, old)
		if next != nil {
			next.useMachine, next.machine = old.useMachine, nil
			r.grant = next
		}
		return e
	})
	if e != nil {
		return nil, e
	}
	previous := slices.Clone(m.confirmedJoins)
	ack, e := m.publish(ctx)
	if e != nil {
		return nil, e
	}
	if len(m.confirmedJoins) == 0 {
		return nil, ErrRoomKeyGrant
	}
	fresh := m.confirmedJoins[len(m.confirmedJoins)-1]
	if fresh.id != id.EventID(ack) || len(previous) == 0 || !recipients.Current() {
		return nil, ErrRoomKeyGrant
	}
	for _, old := range previous {
		if old.id == fresh.id {
			return nil, ErrRoomKeyGrant
		}
	}
	return &LocalStickyReplacement{owner: m.scope.Owner, old: previous, fresh: fresh, current: recipients.Current}, nil
}

// Close must be called before closing the owning device profile. A failed
// tombstone retains the grant for an explicit retry under the same identity
// and room; it never republishes the old join or guesses remote withdrawal.
func (r *ProfileStickyRoom) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.settled {
		return nil
	}
	if ctx == nil || ctx.Err() != nil {
		return ErrStickyPublicationUnsettled
	}
	if r.Member != nil {
		if e := errors.Join(r.Member.WithdrawRing(ctx), r.Member.Leave(ctx)); e != nil {
			return e
		}
	}
	if r.grant != nil {
		if e := r.grant.Retire(ctx); e != nil {
			return e
		}
	}
	r.settled = true
	return nil
}

// FocusPermit fetches credentials for exactly this prepared device and
// already agreed membership, never another account or SFU.
func (p *GoDeviceProfile) FocusPermit(ctx context.Context, owner focus.Owner, target focus.Target, policy focus.LocalPolicy, features focus.Features, current func() bool) (focus.JoinPermit, *focus.TokenLease, error) {
	if !p.Live() || ctx == nil || ctx.Err() != nil || current == nil || !current() ||
		owner.User != p.pin.User || owner.Device != p.pin.Device || !p.auth.AllowsTarget(target) {
		return focus.JoinPermit{}, nil, ErrGoDeviceProfile
	}
	lease, e := focus.NewTokenLease(owner, policy)
	if e != nil {
		return focus.JoinPermit{}, nil, e
	}
	ticket, e := lease.Begin(owner, target)
	if e != nil {
		lease.Close()
		return focus.JoinPermit{}, nil, e
	}
	if _, e = lease.Fetch(ctx, ticket, false, p.auth, features); e != nil || !p.Live() || !current() {
		lease.Close()
		return focus.JoinPermit{}, nil, errors.Join(ErrGoDeviceProfile, e)
	}
	permit, e := lease.RoomPermit(ticket)
	if e != nil {
		lease.Close()
		return focus.JoinPermit{}, nil, e
	}
	return permit, lease, nil
}
