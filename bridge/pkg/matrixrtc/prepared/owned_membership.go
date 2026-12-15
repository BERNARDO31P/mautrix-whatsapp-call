//go:build goolm

package prepared

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/leave"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix/crypto"
)

var ErrOwnedMembership = errors.New("MatrixRTC local membership is no longer current")

type OwnedMembershipPlan struct {
	Format                  membership.Format
	Room, Slot              string
	Target                  focus.Target
	State                   crypto.StateStore
	Video, StableMemberType bool
	LegacyJournal           *leave.Journal
	LegacyDelayedLeave      time.Duration
	RoomRecipients          RoomRecipients
	Current, CleanupCurrent func() bool
	CanAlert                func(string) bool
}

type OwnedMembershipReceipt struct {
	Owner     focus.Owner
	Format    membership.Format
	EventID   string
	CreatedMS uint64
	ExpiresAt time.Time
}

type OwnedMembership struct {
	profile     *GoDeviceProfile
	plan        OwnedMembershipPlan
	owner       focus.Owner
	legacy      *ProfileLegacyRoom
	sticky      *ProfileStickyRoom
	lifetime    context.Context
	cancel      context.CancelFunc
	started     atomic.Bool
	maintaining atomic.Bool
	closed      atomic.Bool
	last        atomic.Pointer[OwnedMembershipReceipt]
	mu          sync.Mutex
}

func (p *GoDeviceProfile) NewOwnedMembership(task, lifetime context.Context, cfg OwnedMembershipPlan) (*OwnedMembership, error) {
	if !p.Live() || task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil ||
		cfg.Room == "" || cfg.Slot == "" || cfg.Current == nil || !cfg.Current() ||
		cfg.CleanupCurrent == nil || !cfg.CleanupCurrent() {
		return nil, ErrOwnedMembership
	}
	owned := focus.Owner{Room: cfg.Room, Slot: cfg.Slot, User: p.pin.User, Device: p.pin.Device}
	var e error
	switch cfg.Format {
	case membership.MSC:
		if cfg.Target.Flow != focus.MSC4195 || cfg.State == nil {
			return nil, ErrOwnedMembership
		}
		owned.Member, e = NewStickyMemberID()
		if e != nil {
			return nil, e
		}
	case membership.RoomState:
		if cfg.Target.Flow != focus.LegacyOpenID || cfg.LegacyJournal == nil {
			return nil, ErrOwnedMembership
		}
		owned.Member = p.pin.User + ":" + p.pin.Device
	default:
		return nil, ErrOwnedMembership
	}
	ctx, cancel := context.WithCancel(lifetime)
	m := &OwnedMembership{profile: p, plan: cfg, owner: owned, lifetime: ctx, cancel: cancel}
	switch cfg.Format {
	case membership.MSC:
		m.sticky, e = p.PrepareStickyRoom(task, cfg.State, StickyScope{Owner: owned, Transport: cfg.Target,
			Video: cfg.Video, StableMemberType: cfg.StableMemberType, JoinCurrent: m.localCurrent, CleanupCurrent: cfg.CleanupCurrent, CanAlert: cfg.CanAlert,
		}, cfg.RoomRecipients)
	case membership.RoomState:
		m.legacy, e = p.PrepareLegacyRoom(task, cfg.LegacyJournal, LegacyRoomPlan{Owner: owned, Target: cfg.Target,
			Video: cfg.Video, DelayedLeave: cfg.LegacyDelayedLeave, Current: m.localCurrent, CleanupCurrent: cfg.CleanupCurrent})
	}
	if e != nil {
		cancel()
		if m.sticky != nil || m.legacy != nil {
			return m, e
		}
		return nil, e
	}
	return m, nil
}
func (m *OwnedMembership) localCurrent() bool {
	return m != nil && !m.closed.Load() && m.lifetime.Err() == nil && m.profile.Live() && m.plan.Current()
}
func (m *OwnedMembership) Context() context.Context { return m.lifetime }

// Live is an instantaneous local send fence without any SDK/network calls.
func (m *OwnedMembership) Live() bool {
	if !m.localCurrent() {
		return false
	}
	r := m.last.Load()
	return r != nil && time.Now().Before(r.ExpiresAt)
}
func (m *OwnedMembership) Receipt() (OwnedMembershipReceipt, bool) {
	if !m.Live() {
		return OwnedMembershipReceipt{}, false
	}
	if r := m.last.Load(); r != nil {
		return *r, true
	}
	return OwnedMembershipReceipt{}, false
}

func (m *OwnedMembership) snapshot() (OwnedMembershipReceipt, bool) {
	r := OwnedMembershipReceipt{Owner: m.owner, Format: m.plan.Format}
	switch m.plan.Format {
	case membership.MSC:
		var ok bool
		r.EventID, r.ExpiresAt, ok = m.sticky.Member.Latest()
		return r, ok
	case membership.RoomState:
		receipt, ok := m.legacy.Latest(time.Now())
		r.EventID, r.CreatedMS, r.ExpiresAt = receipt.Event, receipt.CreatedMS, receipt.ExpiresAt
		return r, ok
	default:
		return r, false
	}
}

// Join sends one owned membership and verifies its local receipt. The
// connected actor still checks an independently observed joined roster.
func (m *OwnedMembership) Join(task context.Context) (OwnedMembershipReceipt, error) {
	if !m.localCurrent() || task == nil || task.Err() != nil || !m.started.CompareAndSwap(false, true) {
		return OwnedMembershipReceipt{}, ErrOwnedMembership
	}
	ctx, cancel := context.WithCancel(task)
	stop := context.AfterFunc(m.lifetime, cancel)
	defer func() { stop(); cancel() }()
	m.mu.Lock()
	defer m.mu.Unlock()
	if ctx.Err() != nil || !m.localCurrent() {
		return OwnedMembershipReceipt{}, ErrOwnedMembership
	}
	var e error
	if m.sticky != nil {
		_, e = m.sticky.Member.Join(ctx)
	} else {
		_, e = m.legacy.Join(ctx)
	}
	if e != nil || !m.localCurrent() {
		m.cancel()
		return OwnedMembershipReceipt{}, errors.Join(ErrOwnedMembership, e)
	}
	r, ok := m.snapshot()
	if !ok {
		m.cancel()
		return OwnedMembershipReceipt{}, ErrOwnedMembership
	}
	m.last.Store(&r)
	return r, nil
}

// Maintain blocks until the membership fails or is cancelled. It refreshes
// the original stable member/legacy created_ts and leaves the independent
// scope cleanup to Close. The controlled caller should run this once.
func (m *OwnedMembership) Maintain(ctx context.Context) error {
	if !m.Live() || ctx == nil || !m.maintaining.CompareAndSwap(false, true) {
		return ErrOwnedMembership
	}
	interval := 2 * time.Minute
	if m.legacy != nil {
		interval = m.plan.LegacyDelayedLeave / 3
	}
	if interval <= 0 {
		return ErrOwnedMembership
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	ownerCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(m.lifetime, cancel)
	defer func() { stop(); cancel(); m.cancel() }()
	for m.Live() {
		select {
		case <-ownerCtx.Done():
			return ownerCtx.Err()
		case <-tick.C:
			err := func() error {
				m.mu.Lock()
				defer m.mu.Unlock()
				if !m.Live() {
					return ErrOwnedMembership
				}
				task, done := context.WithTimeout(ownerCtx, min(interval, 8*time.Second))
				defer done()
				var e error
				if m.sticky != nil {
					_, e = m.sticky.Member.Refresh(task)
				} else {
					_, e = m.legacy.Heartbeat(task)
				}
				if e != nil {
					return e
				}
				r, ok := m.snapshot()
				if !ok {
					return ErrOwnedMembership
				}
				m.last.Store(&r)
				return nil
			}()
			if err != nil {
				return err
			}
		}
	}
	return ErrOwnedMembership
}

// ExpandStickyAudience republishes the same already-owned encrypted MSC
// member for an exact verified superset. It does not open a second
// membership, change the receipt's stable identity, or start media.
func (m *OwnedMembership) ExpandStickyAudience(ctx context.Context, recipients RoomRecipients) (*LocalStickyReplacement, error) {
	return m.swapStickyAudience(ctx, recipients)
}

// SelectHumanAndExpandStickyAudience transitions from an invitation offered
// to several independently verified devices of one Matrix user. Only the
// exact accepted device and the newly approved group publishers share the
// replacement signalling key.
func (m *OwnedMembership) SelectHumanAndExpandStickyAudience(ctx context.Context, recipients RoomRecipients, human admission.DeviceProof) (*LocalStickyReplacement, error) {
	if !human.Confirmed || human.User == "" || human.Device == "" {
		return nil, ErrOwnedMembership
	}
	recipients.selectApprovedHuman = &human
	return m.swapStickyAudience(ctx, recipients)
}

// RetainStickyAudience rotates to an exact previously approved subset
// after a confirmed group retirement. Retaining the same human device is
// required, and no unrecognized recipient can be added with this API.
func (m *OwnedMembership) RetainStickyAudience(ctx context.Context, recipients RoomRecipients, human admission.DeviceProof) (*LocalStickyReplacement, error) {
	if !human.Confirmed || human.User == "" || human.Device == "" {
		return nil, ErrOwnedMembership
	}
	recipients.retainExact = &human
	return m.swapStickyAudience(ctx, recipients)
}

// RenewCertifiedGroupAudience adds independently authorized recipients
// only after the previous children can prove their own exact withdrawal.
// It always requires continuity of the original human device.
func (m *OwnedMembership) RenewCertifiedGroupAudience(ctx context.Context, recipients RoomRecipients, human admission.DeviceProof, withdrawn []*LocalStickyDeparture) (*LocalStickyReplacement, error) {
	if m == nil || !human.Confirmed || human.User == "" || human.Device == "" || len(withdrawn) == 0 || len(withdrawn) > 32 {
		return nil, ErrOwnedMembership
	}
	devices := make(map[string]string, len(withdrawn))
	for _, d := range withdrawn {
		if d == nil || d.local.owner.Room != m.owner.Room || d.local.owner.Slot != m.owner.Slot ||
			d.local.current == nil || !d.local.current() || !time.Now().Before(d.local.fresh.expires) ||
			d.local.owner.User == human.User || devices[d.local.owner.User] != "" {
			return nil, ErrOwnedMembership
		}
		devices[d.local.owner.User] = d.local.owner.Device
	}
	recipients.retainExact, recipients.certifiedRetirements = &human, devices
	return m.swapStickyAudience(ctx, recipients)
}

func (m *OwnedMembership) swapStickyAudience(ctx context.Context, recipients RoomRecipients) (*LocalStickyReplacement, error) {
	if m == nil || ctx == nil || ctx.Err() != nil {
		return nil, ErrOwnedMembership
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sticky == nil || !m.Live() || string(recipients.Room) != m.owner.Room {
		return nil, ErrOwnedMembership
	}
	receipt, e := m.sticky.replaceAudienceAndRefresh(ctx, m.profile, recipients)
	if e != nil {
		return nil, e
	}
	r, ok := m.snapshot()
	if !ok || r.Owner != m.owner || r.Format != m.plan.Format {
		m.cancel()
		return nil, ErrOwnedMembership
	}
	m.last.Store(&r)
	return receipt, nil
}

// ConfirmedStickyWithdrawal returns an opaque exact encrypted leave receipt
// for a locally owned child during group re-admission. A timed out or
// uncertain leave cannot supply it.
func (m *OwnedMembership) ConfirmedStickyWithdrawal() *LocalStickyWithdrawal {
	if m == nil || m.sticky == nil || m.sticky.Member == nil || !m.closed.Load() {
		return nil
	}
	return m.sticky.Member.withdrawal()
}

// Notify sends the owned dialect’s scoped encrypted notice.

func (m *OwnedMembership) Notify(ctx context.Context, target string, direct bool, alone func() bool) (string, error) {
	if !m.Live() || ctx == nil {
		return "", ErrOwnedMembership
	}
	if m.sticky != nil {
		return m.sticky.Member.Notify(ctx, target, direct, alone)
	}
	if m.legacy != nil {
		return m.legacy.Notify(ctx, m.plan.State, m.plan.RoomRecipients, target, direct, alone, m.plan.CanAlert)
	}
	return "", ErrOwnedMembership
}

func (m *OwnedMembership) Close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.closed.Store(true)
	m.last.Store(nil)
	m.cancel()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sticky != nil {
		return m.sticky.Close(ctx)
	}
	if m.legacy != nil {
		return m.legacy.Close(ctx)
	}
	return nil
}
