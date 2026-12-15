package prepared

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var ErrRoomKeyGrant = errors.New("MatrixRTC room key distribution was not approved or current")
var megolmRoomLanes [64]sync.Mutex

type RoomRecipients struct {
	Room     id.RoomID
	Approved []admission.DeviceProof
	// Current covers the independently authenticated room and the unchanged
	// list of approved devices. Each device must already have an Olm session.
	Current              func() bool
	CleanupCurrent       func() bool
	retainExact          *admission.DeviceProof
	certifiedRetirements map[string]string
	selectApprovedHuman  *admission.DeviceProof
	backup               func(RoomBackupGrant, *crypto.InboundGroupSession)
}

// MegolmRoomGrant owns the Megolm session for encrypted room signalling, not
// the separate per-member media keys. Closing a grant does not erase history.
type MegolmRoomGrant struct {
	machine    *crypto.OlmMachine
	useMachine machineOperation
	lease      Lease
	room       id.RoomID
	session    id.SessionID
	owner      Pin
	current    func() bool
	recipients []admission.DeviceProof
	cleanup    func() bool
	lane       uint8
	retired    atomic.Bool
}

func roomLane(own Pin, room id.RoomID) uint8 {
	h := sha256.Sum256([]byte(own.User + "\x00" + own.Device + "\x00" + string(room)))
	return h[0] % uint8(len(megolmRoomLanes))
}

// PrepareMegolmRoom distributes the fresh room session only to explicit
// already-verified devices using scoped Olm. No generic ShareGroupSession
// call, wildcard fan-out, or unverified device receives the new room key.
func PrepareMegolmRoom(ctx context.Context, machine *crypto.OlmMachine, auth *focus.Authorization, lease Lease, own Pin, plan RoomRecipients) (*MegolmRoomGrant, error) {
	return prepareMegolmRoom(ctx, machine, auth, lease, own, plan, nil)
}

// prepareMegolmRoom may replace only the exact previously delivered grant
// owned by this profile. It never removes the old slot before sharing.
func prepareMegolmRoom(ctx context.Context, machine *crypto.OlmMachine, auth *focus.Authorization, lease Lease, own Pin, plan RoomRecipients, prior *MegolmRoomGrant) (*MegolmRoomGrant, error) {
	if ctx == nil || machine == nil || machine.CryptoStore == nil || machine.Client == nil || auth == nil ||
		!auth.OwnsSDKClient(machine.Client.Client) || lease == nil || !lease.Live() || plan.Current == nil || !plan.Current() ||
		!strings.HasPrefix(plan.Room.String(), "!") || len(plan.Room) <= 1 || len(plan.Room) > 512 ||
		len(plan.Approved) == 0 || len(plan.Approved) > 33 ||
		string(machine.Client.UserID) != own.User || string(machine.Client.DeviceID) != own.Device || !sameAccount(machine.GetAccount(), own) {
		return nil, ErrRoomKeyGrant
	}
	bound, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	allowed := append([]admission.DeviceProof(nil), plan.Approved...)
	seen := make(map[[2]string]bool)
	for _, recipient := range allowed {
		key := [2]string{recipient.User, recipient.Device}
		if !recipient.Confirmed || recipient.User == "" || recipient.Device == "" || recipient.Device == "*" ||
			recipient.User == own.User && recipient.Device == own.Device || seen[key] ||
			recipient.SigningKey == ([32]byte{}) || recipient.IdentityKey == ([32]byte{}) {
			return nil, ErrRoomKeyGrant
		}
		seen[key] = true
	}
	laneNum := roomLane(own, plan.Room)
	lane := &megolmRoomLanes[laneNum]
	lane.Lock()
	defer lane.Unlock()
	live := func() bool { return bound.Err() == nil && lease.Live() && plan.Current() }
	if !live() {
		return nil, ErrRoomKeyGrant
	}
	existing, err := machine.CryptoStore.GetOutboundGroupSession(bound, plan.Room)
	if err != nil {
		return nil, errors.Join(ErrRoomKeyGrant, err)
	}
	if prior == nil {
		if existing != nil {
			return nil, ErrRoomKeyGrant
		}
	} else if prior.owner != own || prior.room != plan.Room || prior.lane != laneNum ||
		existing == nil || !existing.Shared || existing.ID() != prior.ExpectedSession(true) ||
		!permitsRoomAudienceChange(prior.recipients, allowed, plan) {
		return nil, ErrRoomKeyGrant
	}
	session, err := crypto.NewOutboundGroupSession(plan.Room, nil, nil)
	if err != nil {
		return nil, err
	}
	session.MaxAge = 10 * time.Minute
	content := session.ShareContent()
	signing, curve, err := machine.GetAccount().Internal.IdentityKeys()
	if err != nil {
		return nil, err
	}
	ownInbound, err := crypto.NewInboundGroupSession(curve, signing, plan.Room, session.Internal.Key(), session.MaxAge, session.MaxMessages, nil, false)
	if err != nil {
		return nil, err
	}
	ownInbound.SourceUser = id.UserID(own.User)
	for _, recipient := range allowed {
		if !live() {
			return nil, ErrRoomKeyGrant
		}
		if err = sendExactOlm(bound, machine, auth, recipient, event.ToDeviceRoomKey, content, live); err != nil {
			return nil, errors.Join(ErrRoomKeyGrant, err)
		}
	}
	if !live() {
		return nil, ErrRoomKeyGrant
	}
	// A delivered but unpublished session is harmless. Publishing or reusing
	// a partly delivered one would not be. Only commit once all sends passed.
	if err = machine.StoreGroupSession(bound, ownInbound); err != nil {
		return nil, err
	}
	if !live() {
		return nil, ErrRoomKeyGrant
	}
	session.Shared = true
	if err = machine.CryptoStore.AddOutboundGroupSession(bound, session); err != nil {
		return nil, err
	}
	grant := &MegolmRoomGrant{machine: machine, lease: lease, room: plan.Room, session: session.ID(), owner: own, current: plan.Current, cleanup: plan.CleanupCurrent, lane: laneNum, recipients: allowed}
	offerBackup := func() {
		if plan.backup != nil && !grant.retired.Load() && lease.Live() && plan.Current() {
			plan.backup(RoomBackupGrant{Owner: own, Room: plan.Room, Session: grant.session, Sender: curve, Signing: signing,
				Current: func() bool { return !grant.retired.Load() && lease.Live() && plan.Current() }}, ownInbound)
		}
	}
	if prior != nil {
		// The store's per-owner/per-room upsert has committed. Keep this
		// exact grant even if authorization expires during the write, so
		// scoped cleanup can retire it. Never fall back to the former key.
		prior.retired.Store(true)
		if !live() {
			return grant, ErrRoomKeyGrant
		}
		offerBackup()
		return grant, nil
	}
	if !live() {
		grant.retired.Store(true)
		// The caller holds the account's identity/room lane. Do not remove a
		// replacement session and do not call back into the lane while locked.
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		current, err := machine.CryptoStore.GetOutboundGroupSession(cleanup, plan.Room)
		if err == nil && lease.Live() && current != nil && current.ID() == session.ID() {
			err = machine.CryptoStore.RemoveOutboundGroupSession(cleanup, plan.Room)
		}
		return nil, errors.Join(ErrRoomKeyGrant, err)
	}
	offerBackup()
	return grant, nil
}

// preservesExactAudience retains the previously authorized human/device pin
// during a pair-to-group expansion. A rekey must not make a new identity
// look like continuity, or deliver to the former audience by accident.
func permitsRoomAudienceChange(prior, next []admission.DeviceProof, p RoomRecipients) bool {
	if p.selectApprovedHuman == nil {
		return permitsCertifiedAudienceChange(prior, next, p.retainExact, p.certifiedRetirements)
	}
	if p.retainExact != nil || len(p.certifiedRetirements) != 0 || len(prior) == 0 || len(next) < 2 {
		return false
	}
	human := *p.selectApprovedHuman
	old, new := false, false
	for _, previous := range prior {
		if previous.User != human.User {
			return false
		}
		old = old || previous == human
	}
	for _, selected := range next {
		if selected.User == human.User && selected != human {
			return false
		}
		new = new || selected == human
	}
	return old && new
}

func permitsAudienceChange(previous, next []admission.DeviceProof, keep *admission.DeviceProof) bool {
	return permitsCertifiedAudienceChange(previous, next, keep, nil)
}

func permitsCertifiedAudienceChange(previous, next []admission.DeviceProof, keep *admission.DeviceProof, retired map[string]string) bool {
	if keep == nil {
		return len(retired) == 0 && preservesExactAudience(previous, next)
	}
	// Only an exact subset may be used after a completed group retirement.
	// Neither the human's device nor any approved survivor can be repinned.
	foundOld, foundNext := false, false
	for _, p := range previous {
		if p == *keep {
			foundOld = true
			break
		}
	}
	for _, current := range next {
		match := false
		for _, p := range previous {
			if p == current {
				match = true
				break
			}
		}
		if !match {
			// The complete previously approved publishing audience
			// must have independently confirmed local withdrawals
			// before any new publisher can receive a replacement key.
			if len(retired) == 0 {
				return false
			}
			for _, p := range previous {
				if p != *keep && (retired[p.User] != p.Device || current.User == p.User) {
					return false
				}
			}
		}
		if current == *keep {
			foundNext = true
		}
	}
	return foundOld && foundNext
}

func preservesExactAudience(original, next []admission.DeviceProof) bool {
	if len(original) == 0 || len(next) < len(original) {
		return false
	}
	for _, want := range original {
		found := false
		for _, p := range next {
			if p == want {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// ExpectedSession is the pinned session identifier captured after exact
// delivery. The actual send verifies that this very session is still stored.
// It can safely be used in a callback already holding the profile owner.
func (g *MegolmRoomGrant) ExpectedSession(cleanup bool) id.SessionID {
	if g == nil || g.retired.Load() || !g.lease.Live() {
		return ""
	}
	current := g.current
	if cleanup && g.cleanup != nil {
		current = g.cleanup
	}
	if current == nil || !current() {
		return ""
	}
	return g.session
}

func (g *MegolmRoomGrant) withMachine(ctx context.Context, work func(context.Context, *crypto.OlmMachine) error) error {
	if g.useMachine != nil {
		return g.useMachine(ctx, work)
	}
	if g.machine == nil {
		return ErrRoomKeyGrant
	}
	return work(ctx, g.machine)
}

func (g *MegolmRoomGrant) ConfirmedSession(ctx context.Context) id.SessionID {
	if ctx == nil || ctx.Err() != nil || g.ExpectedSession(false) == "" {
		return ""
	}
	var result id.SessionID
	e := g.withMachine(ctx, func(work context.Context, m *crypto.OlmMachine) error {
		active, e := m.CryptoStore.GetOutboundGroupSession(work, g.room)
		if e != nil || active == nil || !active.Shared || active.ID() != g.ExpectedSession(false) {
			return ErrRoomKeyGrant
		}
		result = active.ID()
		return nil
	})
	if e != nil {
		return ""
	}
	return result
}

func (g *MegolmRoomGrant) Retire(ctx context.Context) error {
	if g == nil {
		return nil
	}
	g.retired.Store(true)
	if ctx == nil || ctx.Err() != nil || !g.lease.Live() {
		return ErrRoomKeyGrant
	}
	return g.withMachine(ctx, func(work context.Context, m *crypto.OlmMachine) error {
		// A profile always takes the device owner before the room lane.
		lane := &megolmRoomLanes[g.lane]
		lane.Lock()
		defer lane.Unlock()
		active, e := m.CryptoStore.GetOutboundGroupSession(work, g.room)
		if e != nil || active == nil || active.ID() != g.session {
			return e
		}
		return m.CryptoStore.RemoveOutboundGroupSession(work, g.room)
	})
}
