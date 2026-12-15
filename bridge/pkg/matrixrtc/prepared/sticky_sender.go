package prepared

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	stickyFallbackLifetime = 5 * time.Minute
	noticeLifetime         = 90 * time.Second
)

var ErrStickyPublicationUnsettled = errors.New("MatrixRTC sticky publication settlement is unconfirmed")

// NewStickyMemberID creates an independent identifier for each join. It must
// not be reused after an ambiguous join or leave.
func NewStickyMemberID() (string, error) {
	var random [16]byte
	_, err := rand.Read(random[:])
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(random[:]), nil
}

type StickyScope struct {
	Owner            focus.Owner
	Transport        focus.Target
	StableMemberType bool
	Video            bool

	// JoinCurrent covers actual gateway/Matrix room ownership. CleanupCurrent
	// survives normal call end only for this exact prepared identity and room.
	JoinCurrent, CleanupCurrent func() bool
	// ConfirmedMegolmSession is supplied by the account's explicit key-sharing
	// owner. It must not share a session to a broad or unverified recipient set.
	ConfirmedMegolmSession func() id.SessionID
	// CleanupMegolmSession uses only the same already distributed key for
	// exact tombstones after normal call liveness ends. Never distribute a
	// replacement key merely to attempt cleanup.
	CleanupMegolmSession func() id.SessionID
	CanAlert             func(user string) bool
}

type StickyMembership struct {
	machine       *crypto.OlmMachine
	useMachine    machineOperation
	authorization *focus.Authorization
	lease         Lease
	scope         StickyScope

	op                                           sync.Mutex
	attempted, active, left, uncertain           bool
	acknowledged                                 string
	expires                                      time.Time
	noticeAttempted, noticeRing, noticeWithdrawn bool
	confirmedJoins                               []localStickyReceipt
	confirmedLeave                               localStickyReceipt
}

func NewStickyMembership(ctx context.Context, machine *crypto.OlmMachine, authorization *focus.Authorization, lease Lease, own Pin, scope StickyScope) (*StickyMembership, error) {
	o := scope.Owner
	if machine == nil || machine.Client == nil || machine.Client.HomeserverURL == nil || authorization == nil ||
		lease == nil || !lease.Live() || !authorization.OwnsSDKClient(machine.Client.Client) || !authorization.AllowsTarget(scope.Transport) || scope.Transport.Flow != focus.MSC4195 ||
		scope.JoinCurrent == nil || scope.CleanupCurrent == nil || scope.ConfirmedMegolmSession == nil ||
		!scope.JoinCurrent() || !scope.CleanupCurrent() || ctx.Err() != nil || o.User != own.User || o.Device != own.Device ||
		string(machine.Client.UserID) != o.User || string(machine.Client.DeviceID) != o.Device ||
		!sameAccount(machine.GetAccount(), own) || !strings.HasPrefix(o.Room, "!") || len(o.Room) <= 1 ||
		!strings.HasPrefix(o.Slot, "m.call#") || len(o.Slot) <= len("m.call#") || !freshMemberID(o.Member) {
		return nil, ErrStickyPublicationUnsettled
	}
	if err := authorization.VerifySession(ctx, machine.Client.HomeserverURL.String(), machine.Client.AccessToken, o.User, o.Device); err != nil {
		return nil, err
	}
	if !lease.Live() || !scope.JoinCurrent() {
		return nil, focus.ErrStalePublication
	}
	return &StickyMembership{machine: machine, authorization: authorization, lease: lease, scope: scope}, nil
}

type machineOperation func(context.Context, func(context.Context, *crypto.OlmMachine) error) error

func (m *StickyMembership) withMachine(ctx context.Context, work func(context.Context, *crypto.OlmMachine) error) error {
	if m.useMachine != nil {
		return m.useMachine(ctx, work)
	}
	if m.machine == nil {
		return ErrStickyPublicationUnsettled
	}
	return work(ctx, m.machine)
}

func freshMemberID(s string) bool {
	if len(s) != 32 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (m *StickyMembership) latestJoin() map[string]any {
	owner, transport := m.scope.Owner, m.scope.Transport
	app := map[string]string{"type": "m.call", "intent": "m.audio"}
	if m.scope.Video {
		app["intent"] = "m.video"
	}
	publication := map[string]string{"type": "m.livekit", "url": transport.URL, "server_name": transport.ServerName}
	return map[string]any{
		"slot_id":            owner.Slot,
		"msc4354_sticky_key": owner.Member,
		"member":             map[string]string{"id": owner.Member, "membership": "join"},
		"application":        app,
		"transports":         map[string]any{"published": []map[string]string{publication}, "can_subscribe": []string{publication["type"]}},
	}
}

func (m *StickyMembership) tombstone() map[string]any {
	owner := m.scope.Owner
	return map[string]any{"slot_id": owner.Slot, "msc4354_sticky_key": owner.Member, "member": map[string]string{"id": owner.Member, "membership": "leave"}}
}

func (m *StickyMembership) memberEventType() string {
	if m.scope.StableMemberType {
		return membership.StableMember
	}
	return membership.UnstableMember
}

func (m *StickyMembership) send(ctx context.Context, kind string, body map[string]any, duration time.Duration, current func() bool, before func(), cleanup bool, receipt func(string, []byte)) (string, error) {
	valid := func() bool { return ctx.Err() == nil && m.lease.Live() && current() }
	if !valid() {
		return "", focus.ErrStalePublication
	}
	var cap focus.StickyCapability
	if duration > 0 {
		var err error
		cap, err = m.authorization.StickyEvents(ctx)
		if err != nil {
			return "", err
		}
	}
	if !valid() {
		return "", focus.ErrStalePublication
	}
	confirmed := m.scope.ConfirmedMegolmSession
	if cleanup && m.scope.CleanupMegolmSession != nil {
		confirmed = m.scope.CleanupMegolmSession
	}
	approved := confirmed()
	if approved == "" {
		return "", ErrStickyPublicationUnsettled
	}
	var raw json.RawMessage
	// Encrypt through a freshly opened verified profile machine where
	// available; the state of the publication/receipt lives here, not in
	// that ephemeral SDK object. Don't advance a different Megolm session.
	err := m.withMachine(ctx, func(work context.Context, mach *crypto.OlmMachine) error {
		if !valid() || confirmed() != approved {
			return focus.ErrStalePublication
		}
		selected, e := mach.CryptoStore.GetOutboundGroupSession(work, id.RoomID(m.scope.Owner.Room))
		if e != nil || selected == nil || !selected.Shared || selected.ID() != approved {
			return errors.Join(ErrStickyPublicationUnsettled, e)
		}
		encrypted, e := mach.EncryptMegolmEvent(work, id.RoomID(m.scope.Owner.Room), event.NewEventType(kind), body)
		if e != nil {
			return e
		}
		if encrypted == nil || encrypted.SessionID != approved {
			return ErrStickyPublicationUnsettled
		}
		raw, e = json.Marshal(encrypted)
		return e
	})
	if err != nil {
		return "", err
	}
	txn, err := NewStickyMemberID()
	if err != nil {
		return "", err
	}
	stillOK := func() bool { return valid() && confirmed() == approved }
	if !stillOK() {
		return "", focus.ErrStalePublication
	}
	if before != nil {
		before()
	}
	if duration == 0 {
		return m.authorization.SendEncryptedRTCTimeline(ctx, m.scope.Owner.Room, txn, raw, stillOK)
	}
	ack, err := m.authorization.SendEncryptedSticky(ctx, cap, m.scope.Owner.Room, txn, duration, raw, stillOK)
	if err == nil && receipt != nil {
		receipt(ack, raw)
	}
	return ack, err
}

// Join cannot try a new transaction on the same member after an ambiguous
// response. Five-minute expiry is the source's deliberate fallback: do not
// create an ordinary delayed event on a server without proven delayed sticky.
func (m *StickyMembership) Join(ctx context.Context) (string, error) {
	m.op.Lock()
	defer m.op.Unlock()
	if m.attempted || m.left || m.uncertain {
		return "", ErrStickyPublicationUnsettled
	}
	return m.publish(ctx)
}

func (m *StickyMembership) Refresh(ctx context.Context) (string, error) {
	m.op.Lock()
	defer m.op.Unlock()
	if !m.active || m.left || m.uncertain || !time.Now().Before(m.expires) {
		return "", ErrStickyPublicationUnsettled
	}
	return m.publish(ctx)
}

func (m *StickyMembership) publish(ctx context.Context) (string, error) {
	started := time.Now()
	attempted := false
	ack, err := m.send(ctx, m.memberEventType(), m.latestJoin(), stickyFallbackLifetime, m.scope.JoinCurrent, func() {
		m.attempted = true
		attempted = true
	}, false, func(ack string, raw []byte) {
		if digest, ok := stickyEnvelopeDigest(raw); ok {
			for len(m.confirmedJoins) > 0 && !started.Before(m.confirmedJoins[0].expires) {
				m.confirmedJoins = m.confirmedJoins[1:]
			}
			if len(m.confirmedJoins) >= maxLocalStickyPredecessors {
				m.confirmedJoins = m.confirmedJoins[1:]
			}
			m.confirmedJoins = append(m.confirmedJoins, localStickyReceipt{id: id.EventID(ack), digest: digest, expires: started.Add(stickyFallbackLifetime)})
		}
	})
	if err != nil {
		if attempted && !errors.Is(err, focus.ErrStalePublication) {
			m.uncertain = true
			m.active = false
		}
		return "", err
	}
	m.active, m.acknowledged, m.expires = true, ack, started.Add(stickyFallbackLifetime)
	return ack, nil
}

func (m *StickyMembership) Latest() (string, time.Time, bool) {
	m.op.Lock()
	defer m.op.Unlock()
	return m.acknowledged, m.expires, m.active && !m.uncertain && !m.left && m.lease.Live() && m.scope.JoinCurrent() && time.Now().Before(m.expires)
}

func (m *StickyMembership) Leave(ctx context.Context) error {
	m.op.Lock()
	defer m.op.Unlock()
	if m.left {
		if m.uncertain {
			return ErrStickyPublicationUnsettled
		}
		return nil
	}
	m.active = false
	if !m.attempted {
		m.left = true
		return nil
	}
	started := time.Now()
	_, err := m.send(ctx, m.memberEventType(), m.tombstone(), stickyFallbackLifetime, m.scope.CleanupCurrent, nil, true, func(ack string, raw []byte) {
		if digest, ok := stickyEnvelopeDigest(raw); ok {
			m.confirmedLeave = localStickyReceipt{id: id.EventID(ack), digest: digest, expires: started.Add(stickyFallbackLifetime)}
		}
	})
	if err != nil {
		return errors.Join(ErrStickyPublicationUnsettled, err)
	}
	m.left = true
	// A timed-out earlier publication can still arrive after a confirmed
	// leave. Do not label that case settled or reuse its member id; allow the
	// fallback expiry and separately verified local observation to clear it.
	if m.uncertain {
		return ErrStickyPublicationUnsettled
	}
	return nil
}

func (m *StickyMembership) withdrawal() *LocalStickyWithdrawal {
	m.op.Lock()
	defer m.op.Unlock()
	at := time.Now()
	if !m.left || m.uncertain || m.confirmedLeave.id == "" || len(m.confirmedJoins) == 0 ||
		!at.Before(m.confirmedLeave.expires) || !m.lease.Live() || !m.scope.CleanupCurrent() {
		return nil
	}
	seen := make(map[id.EventID]bool, len(m.confirmedJoins))
	for _, old := range m.confirmedJoins {
		if old.id == m.confirmedLeave.id || seen[old.id] {
			return nil
		}
		seen[old.id] = true
	}
	return &LocalStickyWithdrawal{lease: m.lease, local: LocalStickyReplacement{owner: m.scope.Owner,
		old: slices.Clone(m.confirmedJoins), fresh: m.confirmedLeave, current: m.scope.CleanupCurrent}}
}

// Notify sends one call notification for this participation. A direct ring is
// a sticky invite; a group visual notification is not a room-wide ring.
func (m *StickyMembership) Notify(ctx context.Context, target string, direct bool, alone func() bool) (string, error) {
	m.op.Lock()
	defer m.op.Unlock()
	if !m.active || m.left || m.uncertain || m.noticeAttempted || time.Now().After(m.expires) ||
		alone == nil || !alone() || m.scope.CanAlert == nil || !m.scope.CanAlert(target) ||
		target == m.scope.Owner.User || !strings.HasPrefix(target, "@") || !strings.Contains(target, ":") {
		return "", focus.ErrStalePublication
	}
	intent := "audio"
	if m.scope.Video {
		intent = "video"
	}
	stamp := time.Now().UnixMilli()
	notice := map[string]any{"slot_id": m.scope.Owner.Slot,
		"sender_ts": stamp, "lifetime": noticeLifetime.Milliseconds(), "m.call.intent": intent,
		"m.mentions":   map[string]any{"user_ids": []string{target}, "room": false},
		"m.relates_to": map[string]string{"rel_type": "m.reference", "event_id": m.acknowledged}}
	kind := "m.rtc.notification"
	var duration time.Duration
	if direct {
		notice["notification_type"] = "ring"
		notice["msc4354_sticky_key"] = m.scope.Owner.Slot
		duration = 2 * noticeLifetime
		kind = "m.rtc.invite"
	} else {
		notice["notification_type"] = "notification"
		notice["application"] = map[string]any{"type": "m.call", "notification_type": "notification",
			"sender_ts": stamp, "lifetime": noticeLifetime.Milliseconds(), "m.call.intent": intent, "device_id": m.scope.Owner.Device}
		notice["m.text"] = []map[string]string{{"body": "Session started by " + m.scope.Owner.User}}
	}
	if !m.scope.StableMemberType {
		kind = "org.matrix.msc4075.rtc.notification"
	}
	current := func() bool { return m.scope.JoinCurrent() && m.scope.CanAlert(target) && alone() }
	return m.send(ctx, kind, notice, duration, current, func() { m.noticeAttempted = true; m.noticeRing = direct }, false, nil)
}

// WithdrawRing writes the exact slot's replacement sticky notice. It does not
// promise that every deployed client retracts an already delivered alert.
func (m *StickyMembership) WithdrawRing(ctx context.Context) error {
	m.op.Lock()
	defer m.op.Unlock()
	if !m.noticeAttempted || !m.noticeRing || m.noticeWithdrawn {
		return nil
	}
	kind := "m.rtc.invite"
	if !m.scope.StableMemberType {
		kind = "org.matrix.msc4075.rtc.notification"
	}
	if _, err := m.send(ctx, kind, map[string]any{"msc4354_sticky_key": m.scope.Owner.Slot}, 2*noticeLifetime, m.scope.CleanupCurrent, nil, true, nil); err != nil {
		return err
	}
	m.noticeWithdrawn = true
	return nil
}
