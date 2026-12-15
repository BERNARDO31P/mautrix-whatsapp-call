package prepared

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var ErrRoomViewUnavailable = errors.New("local MatrixRTC room view unavailable")

const eventCountLimit = 256
const maxViewAge = 45 * time.Second

// RoomSnapshot holds local feed observations for one room. The sync owner
// alone assigns Epoch/revision, observed timestamp and flags. The slices
// contain the current delivered events, not responses to separate unrelated
// sync generations. Finishing a sync page does not prove roster completeness.
type RoomSnapshot struct {
	Epoch, Revision                                               uint64
	Room                                                          id.RoomID
	ObservedAt                                                    time.Time
	RoomJoined, StateLive, StickyLive, PendingSticky, Interrupted bool
	Encryption                                                    *event.Event
	SlotEvents, LegacyState, Sticky                               []*event.Event
	// JoinedUsers names only explicitly requested users with current JOIN state.
	// Absence is not another membership decision or a complete room roster.
	JoinedUsers map[string]bool
}

type ViewReader struct {
	localReplacement *LocalStickyReplacement
	localDepartures  []*LocalStickyDeparture
	Machine          *crypto.OlmMachine
	Lease            Lease
	Own              Pin
	Room             id.RoomID
	Slot             string
	Format           membership.Format
}

// Apply keeps unreadable visible membership events distinct from a known empty
// observation. Older failing observations cannot revoke a newer revision. A
// loss of feed continuity revokes the current gate even if the old cache is
// still populated. The caller is responsible for apply/expiry on every change.
func (v ViewReader) Apply(ctx context.Context, gate *admission.Gate, expectedUser, expectedDevice string, snapshot RoomSnapshot, now time.Time) (time.Time, error) {
	if gate == nil || v.Lease == nil || v.Room == "" || v.Slot == "" || v.Own.User == "" || snapshot.Room != v.Room ||
		!gate.MatchesControllerDevice(v.Own.Device) || !gate.MatchesCall(string(v.Room), v.Slot, v.Own.User, expectedUser, expectedDevice, v.Format) {
		return time.Time{}, ErrRoomViewUnavailable
	}
	view, e := v.Project(ctx, snapshot, now)
	if e != nil {
		return time.Time{}, errors.Join(e, gate.Observe(view))
	}
	if e = gate.Observe(view); e != nil {
		return time.Time{}, e
	}
	return view.ExpiresAt, nil
}

// Project shares the exact same decryption and membership rules with the
// independent group gate. Returned seeded/live observations do not imply
// complete homeserver delivery; the original sync witness remains required.
func (v ViewReader) Project(ctx context.Context, snapshot RoomSnapshot, now time.Time) (admission.Views, error) {
	view := admission.Views{Epoch: snapshot.Epoch, Revision: snapshot.Revision}
	fail := func(cause error) (admission.Views, error) { return view, errors.Join(ErrRoomViewUnavailable, cause) }
	if ctx == nil || v.Lease == nil || v.Room == "" || snapshot.Room != v.Room || v.Slot == "" || v.Own.User == "" ||
		(v.Format != membership.MSC && v.Format != membership.RoomState) {
		return fail(nil)
	}
	if !v.Lease.Live() || ctx.Err() != nil || snapshot.ObservedAt.IsZero() || now.IsZero() || now.UnixMilli() <= 0 ||
		snapshot.ObservedAt.After(now) || now.Sub(snapshot.ObservedAt) >= maxViewAge ||
		!snapshot.RoomJoined || !snapshot.StateLive || !snapshot.StickyLive || snapshot.PendingSticky || snapshot.Interrupted ||
		len(snapshot.SlotEvents) > eventCountLimit || len(snapshot.Sticky)+len(snapshot.LegacyState) > eventCountLimit {
		return fail(nil)
	}
	if !v.encrypted(snapshot.Encryption) {
		return fail(nil)
	}
	open, err := v.slotOpen(snapshot.SlotEvents)
	if err != nil {
		return fail(err)
	}
	// Expiration is returned to the owner so an otherwise quiet feed cannot
	// keep a previously admitted member alive. Extra frames cannot renew it.
	expires := snapshot.ObservedAt.Add(maxViewAge)
	type stickyWinner struct {
		item       membership.Sticky
		compatible membership.Candidate
		expiry     time.Time
	}
	winners := map[[3]string]stickyWinner{}
	replace := v.localReplacement != nil && v.localReplacement.checkedReplacement(ctx, v, snapshot, now)
	var departures []*LocalStickyDeparture
	for _, d := range v.localDepartures {
		if d.present(v, snapshot, now) {
			departures = append(departures, d)
		}
	}
stickyLoop:
	for _, evt := range snapshot.Sticky {
		for _, d := range departures {
			if d.omits(evt, now) {
				continue stickyLoop
			}
		}
		if replace && v.localReplacement.retiredEnvelope(evt, now) {
			continue
		}
		member, until, err := decodeStickyMember(ctx, v.Machine, v.Lease, v.Own, v.Room, evt, now)
		if errors.Is(err, ErrStickyExpired) || errors.Is(err, ErrStickyOther) {
			continue
		}
		if err != nil {
			return fail(err)
		}
		compatible, err := membership.NormalizeSticky(membership.RoomState, string(v.Room), member)
		if err != nil {
			return fail(err)
		}
		// The protocol keys a sticky map by room, original event type, sender and
		// key. Select greatest expiry only in that exact tuple. An equal-expiry
		// conflict is not sufficient evidence to open the call.
		key := [3]string{member.Event.Type, compatible.Sender, compatible.StickyKey}
		if current, ok := winners[key]; ok {
			if until.Equal(current.expiry) && compatible.EventID != current.compatible.EventID {
				return fail(membership.ErrInvalidMembership)
			}
			if !until.After(current.expiry) {
				continue
			}
		}
		winners[key] = stickyWinner{member, compatible, until}
	}
	var modern, compatibility []membership.Candidate
	for _, winning := range winners {
		compat := winning.compatible
		if compat.Slot == v.Slot {
			compatibility = append(compatibility, compat)
			if winning.expiry.Before(expires) {
				expires = winning.expiry
			}
		}
		candidate, err := membership.NormalizeSticky(membership.MSC, string(v.Room), winning.item)
		if err != nil {
			if compat.Slot == v.Slot && !compat.Left && v.Format == membership.MSC {
				return fail(err)
			}
			continue
		}
		if candidate.Slot == v.Slot {
			modern = append(modern, candidate)
			if winning.expiry.Before(expires) {
				expires = winning.expiry
			}
		}
	}
	events, err := v.legacyEvents(snapshot.LegacyState)
	if err != nil {
		return fail(err)
	}
	var legacy []membership.Candidate
	for _, row := range membership.NormalizeLegacyState(string(v.Room), events, uint64(now.UnixMilli())) {
		if row.Slot == v.Slot {
			legacy = append(legacy, row)
			if row.ExpiresMS <= uint64(expires.UnixMilli()) {
				expires = time.UnixMilli(int64(row.ExpiresMS))
			}
		}
	}
	msc, err := membership.MergePublishedCandidates(membership.MSC, string(v.Room), modern, nil)
	if err != nil {
		return fail(err)
	}
	compat, err := membership.MergePublishedCandidates(membership.RoomState, string(v.Room), compatibility, legacy)
	if err != nil {
		return fail(err)
	}
	if ctx.Err() != nil || !v.Lease.Live() || replace && !v.localReplacement.current() {
		return fail(ctx.Err())
	}
	for _, d := range departures {
		if !d.local.current() {
			return fail(ErrRoomViewUnavailable)
		}
	}
	next := admission.Views{Epoch: view.Epoch, Revision: view.Revision, ExpiresAt: expires, PrimarySeeded: true, AlternateSeeded: true,
		PrimaryLive: true, AlternateLive: true, RoomJoined: true, RoomEncrypted: true, SlotOpenForPerMemberCall: open, Primary: msc, Alternate: compat}
	if v.Format == membership.RoomState {
		next.Primary, next.Alternate = compat, msc
	}
	return next, nil
}

func (v ViewReader) encrypted(e *event.Event) bool {
	if e == nil || e.Type.Type != "m.room.encryption" || e.RoomID != v.Room || e.ID == "" || e.StateKey == nil || *e.StateKey != "" || e.Mautrix.WasEncrypted {
		return false
	}
	var c struct {
		Algorithm string `json:"algorithm"`
	}
	raw, err := strictContent(e)
	return err == nil && strictjson.Decode(raw, &c, false) == nil && c.Algorithm == "m.megolm.v1.aes-sha2"
}

func (v ViewReader) slotOpen(events []*event.Event) (bool, error) {
	var found bool
	var seen = map[string]bool{}
	var open bool
	for _, e := range events {
		if e == nil || e.RoomID != v.Room || e.ID == "" || e.StateKey == nil || e.Mautrix.WasEncrypted {
			return false, ErrRoomViewUnavailable
		}
		if e.Type.Type != "m.rtc.slot" && e.Type.Type != "org.matrix.msc4143.rtc.slot" {
			return false, ErrRoomViewUnavailable
		}
		if *e.StateKey != v.Slot {
			continue
		}
		if seen[e.Type.Type] {
			return false, ErrRoomViewUnavailable
		}
		seen[e.Type.Type] = true
		raw, err := strictContent(e)
		if err != nil {
			return false, err
		}
		var c struct {
			Status      string `json:"status"`
			Application struct {
				Type string `json:"type"`
			} `json:"application"`
			Encryption struct {
				Type string `json:"type"`
			} `json:"encryption"`
		}
		if err := strictjson.Decode(raw, &c, false); err != nil {
			return false, err
		}
		current := c.Status == "open" && c.Application.Type == "m.call" && c.Encryption.Type == "m.per_member"
		if found && current != open {
			return false, ErrRoomViewUnavailable
		}
		found, open = true, current
	}
	return open, nil
}

func (v ViewReader) legacyEvents(events []*event.Event) ([]membership.WireEvent, error) {
	out := make([]membership.WireEvent, 0, len(events))
	seen := map[[2]string]bool{}
	for _, e := range events {
		if e == nil || e.RoomID != v.Room || e.ID == "" || e.StateKey == nil || e.Timestamp <= 0 || e.Mautrix.WasEncrypted ||
			(e.Type.Type != membership.LegacyMember && e.Type.Type != membership.LegacyMemberStable) {
			return nil, ErrRoomViewUnavailable
		}
		key := [2]string{e.Type.Type, *e.StateKey}
		if seen[key] {
			return nil, ErrRoomViewUnavailable
		}
		seen[key] = true
		raw, err := strictContent(e)
		if err != nil {
			return nil, err
		}
		var fields map[string]json.RawMessage
		if err := strictjson.Decode(raw, &fields, false); err != nil {
			return nil, err
		}
		if len(fields) == 0 {
			continue
		}
		if array := fields["memberships"]; array != nil {
			var items []json.RawMessage
			if json.Unmarshal(array, &items) == nil && items != nil && len(items) == 0 && len(fields) == 1 {
				continue
			}
			return nil, ErrRoomViewUnavailable
		}
		var header struct {
			Application string `json:"application"`
			Device      string `json:"device_id"`
			Call        string `json:"call_id"`
		}
		if err := strictjson.Decode(raw, &header, false); err != nil || header.Application == "" || header.Device == "" {
			return nil, ErrRoomViewUnavailable
		}
		out = append(out, membership.WireEvent{Room: string(e.RoomID), Sender: string(e.Sender), ID: string(e.ID), Type: e.Type.Type,
			StateKey: e.StateKey, ServerMS: uint64(e.Timestamp), Content: raw})
	}
	return out, nil
}
