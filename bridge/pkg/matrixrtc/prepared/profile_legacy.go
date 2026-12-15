//go:build goolm

package prepared

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/leave"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type LegacyRoomPlan struct {
	Owner          focus.Owner
	Target         focus.Target
	Video          bool
	DelayedLeave   time.Duration
	Current        func() bool
	CleanupCurrent func() bool
}

// ProfileLegacyRoom owns one verified legacy state publication and delay
// journal record. No encrypted media is enabled by a room-state receipt.
type ProfileLegacyRoom struct {
	profile         *GoDeviceProfile
	plan            LegacyRoomPlan
	member          *leave.LegacyMembership
	mu              sync.Mutex
	closed          bool
	noticeAttempted bool
	noticeGrant     *MegolmRoomGrant
}

func (p *GoDeviceProfile) PrepareLegacyRoom(ctx context.Context, journal *leave.Journal, plan LegacyRoomPlan) (*ProfileLegacyRoom, error) {
	o := plan.Owner
	if !p.Live() || ctx == nil || ctx.Err() != nil || journal == nil ||
		o.User != p.pin.User || o.Device != p.pin.Device || o.Member != o.User+":"+o.Device ||
		plan.Target.Flow != focus.LegacyOpenID || !p.auth.AllowsTarget(plan.Target) ||
		plan.DelayedLeave < time.Second || plan.DelayedLeave > time.Minute || plan.Current == nil || plan.CleanupCurrent == nil ||
		!plan.Current() || !plan.CleanupCurrent() {
		return nil, leave.ErrUnsettled
	}
	current := func() bool { return p.Live() && plan.Current() }
	if _, e := p.auth.OpenDeviceProvisioning(ctx, o.User, o.Device, current); e != nil {
		return nil, e
	}
	return &ProfileLegacyRoom{profile: p, plan: plan, member: &leave.LegacyMembership{
		Journal: journal, Backend: leave.MatrixBackend{Authorization: p.auth}, Owner: leave.Owner{
			Room: o.Room, Slot: o.Slot, User: o.User, Device: o.Device, Member: o.Member,
		}, Target: plan.Target, Video: plan.Video, DelayedTimeout: plan.DelayedLeave, Current: current,
	}}, nil
}
func (r *ProfileLegacyRoom) Join(ctx context.Context) (string, error) {
	if r == nil || ctx == nil {
		return "", leave.ErrUnsettled
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return "", leave.ErrUnsettled
	}
	return r.member.Join(ctx)
}
func (r *ProfileLegacyRoom) Heartbeat(ctx context.Context) (string, error) {
	if r == nil || ctx == nil {
		return "", leave.ErrUnsettled
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return "", leave.ErrUnsettled
	}
	return r.member.Heartbeat(ctx)
}
func (r *ProfileLegacyRoom) Latest(now time.Time) (leave.MembershipReceipt, bool) {
	if r == nil {
		return leave.MembershipReceipt{}, false
	}
	return r.member.Latest(now)
}

// Close can use only the previously claimed exact device/room journal
// ownership. A deadline or transport error never erases the journal.
func (r *ProfileLegacyRoom) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	if ctx == nil || ctx.Err() != nil || !r.profile.Live() || !r.plan.CleanupCurrent() {
		return leave.ErrUnsettled
	}
	current := func() bool { return r.profile.Live() && r.plan.CleanupCurrent() }
	_, e := r.profile.auth.OpenDeviceProvisioning(ctx, r.plan.Owner.User, r.plan.Owner.Device, current)
	if e != nil {
		return errors.Join(leave.ErrUnsettled, e)
	}
	e = r.member.Leave(ctx)
	if r.noticeGrant != nil {
		e = errors.Join(e, r.noticeGrant.Retire(ctx))
	}
	if e == nil {
		r.closed = true
	}
	return e
}

// Notify sends the legacy dialect's scoped sticky RTC notification. Unlike
// an MSC invite it refers to the exact observed legacy state event and has
// no promise of universal client-side withdrawal.
func (r *ProfileLegacyRoom) Notify(ctx context.Context, state crypto.StateStore, recipients RoomRecipients, target string, direct bool, alone func() bool, canAlert func(string) bool) (string, error) {
	if r == nil || ctx == nil || ctx.Err() != nil || state == nil || alone == nil || canAlert == nil || !canAlert(target) {
		return "", ErrStickyPublicationUnsettled
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	receipt, ok := r.member.Latest(time.Now())
	if !ok || r.closed || r.noticeAttempted || !alone() {
		return "", ErrStickyPublicationUnsettled
	}
	p := r.profile
	room := r.plan.Owner.Room
	if recipients.Room != id.RoomID(room) || recipients.Current == nil || len(recipients.Approved) != 1 || recipients.Approved[0].User != target {
		return "", ErrStickyPublicationUnsettled
	}
	task, stop := context.WithTimeout(ctx, 12*time.Second)
	defer stop()
	originalCurrent := recipients.Current
	live := func() bool {
		return task.Err() == nil && p.Live() && r.plan.Current() && originalCurrent() && alone() && canAlert(target)
	}
	recipients.Current = live
	p.addOwnRoomBackup(&recipients)
	before := time.Now()
	cap, e := p.auth.StickyEvents(task)
	if e != nil {
		return "", e
	}
	var raw json.RawMessage
	e = p.WithOlm(task, state, func(work context.Context, m *crypto.OlmMachine) error {
		grant, e := PrepareMegolmRoom(work, m, p.auth, profileLease(p.Live), p.Pin(), recipients)
		if e != nil {
			return e
		}
		r.noticeGrant = grant
		grant.useMachine = func(task context.Context, f func(context.Context, *crypto.OlmMachine) error) error {
			return p.WithOlm(task, state, f)
		}
		grant.machine = nil
		kind := "notification"
		if direct {
			kind = "ring"
		}
		intent := "audio"
		if r.plan.Video {
			intent = "video"
		}
		stamp := before.UnixMilli()
		body := map[string]any{
			"notification_type": kind, "sender_ts": stamp, "lifetime": noticeLifetime.Milliseconds(), "m.call.intent": intent,
			"application": map[string]any{"type": "m.call", "notification_type": kind, "sender_ts": stamp,
				"lifetime": noticeLifetime.Milliseconds(), "m.call.intent": intent, "device_id": r.plan.Owner.Device},
			"m.text":       []map[string]string{{"body": "Session started by " + r.plan.Owner.User}},
			"m.mentions":   map[string]any{"user_ids": []string{target}, "room": false},
			"m.relates_to": map[string]string{"rel_type": "m.reference", "event_id": receipt.Event},
		}
		if !live() {
			return ErrStickyPublicationUnsettled
		}
		encrypted, e := m.EncryptMegolmEvent(work, id.RoomID(room), event.NewEventType("org.matrix.msc4075.rtc.notification"), body)
		if e != nil || encrypted == nil || encrypted.SessionID != grant.ExpectedSession(false) {
			return errors.Join(ErrStickyPublicationUnsettled, e)
		}
		raw, e = json.Marshal(encrypted)
		return e
	})
	if e != nil {
		return "", e
	}
	txn, e := NewStickyMemberID()
	if e != nil || !live() {
		return "", errors.Join(ErrStickyPublicationUnsettled, e)
	}
	r.noticeAttempted = true
	return p.auth.SendEncryptedSticky(task, cap, room, txn, 2*noticeLifetime, raw, live)
}
