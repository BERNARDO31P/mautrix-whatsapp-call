package prepared

import (
	"context"
	"crypto/sha256"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const maxLocalStickyPredecessors = 12

type localStickyReceipt struct {
	id      id.EventID
	digest  [32]byte
	expires time.Time
}

func stickyEnvelopeDigest(raw []byte) ([32]byte, bool) {
	var fields map[string]any
	if len(raw) == 0 || len(raw) > 128*1024 || strictjson.Decode(raw, &fields, false) != nil || fields == nil {
		return [32]byte{}, false
	}
	canonical, e := canonicaljson.CanonicalJSON(raw)
	if e != nil {
		return [32]byte{}, false
	}
	return sha256.Sum256(canonical), true
}

// LocalStickyReplacement is a nonserializable, locally issued receipt. It
// only recognizes exact previous controller publications made by this
// process. It cannot omit an unknown event or prove server delivery.
type LocalStickyReplacement struct {
	owner   focus.Owner
	old     []localStickyReceipt
	fresh   localStickyReceipt
	current func() bool
}

func (r *LocalStickyReplacement) envelopeMatches(e *event.Event, receipt localStickyReceipt, now time.Time) bool {
	if r == nil || e == nil || receipt.id != e.ID || e.Type.Type != event.EventEncrypted.Type || e.StateKey != nil ||
		e.RoomID != id.RoomID(r.owner.Room) || e.Sender != id.UserID(r.owner.User) || !now.Before(receipt.expires) {
		return false
	}
	b, ok := stickyEnvelopeDigest(e.Content.VeryRaw)
	return ok && b == receipt.digest
}

// checkedReplacement confirms the replacement itself was independently
// observed and decrypts as the exact same controller/member/slot. Prior
// acknowledgements without this new authenticated event grant nothing.
func (r *LocalStickyReplacement) checkedReplacement(ctx context.Context, reader ViewReader, snapshot RoomSnapshot, now time.Time) bool {
	if r == nil || r.current == nil || !r.current() || reader.Room != id.RoomID(r.owner.Room) || reader.Slot != r.owner.Slot ||
		reader.Format != membership.MSC || !now.Before(r.fresh.expires) {
		return false
	}
	for _, e := range snapshot.Sticky {
		if !r.envelopeMatches(e, r.fresh, now) {
			continue
		}
		m, err := ProjectStickyMember(ctx, reader.Machine, reader.Lease, reader.Own, reader.Format, reader.Room, e, now)
		return err == nil && !m.Left && m.Room == r.owner.Room && m.Slot == r.owner.Slot && m.Sender == r.owner.User &&
			m.MemberID == r.owner.Member && m.Device == r.owner.Device && m.DeviceKind == membership.Decrypted && r.current()
	}
	return false
}

func (r *LocalStickyReplacement) retiredEnvelope(e *event.Event, now time.Time) bool {
	for _, old := range r.old {
		if r.envelopeMatches(e, old, now) {
			return true
		}
	}
	return false
}

// LocalStickyWithdrawal is produced only after the dedicated child device
// actually encrypts its own leave and receives the exact event ID.
type LocalStickyWithdrawal struct {
	lease Lease
	local LocalStickyReplacement
}

// LocalStickyDeparture joins the locally recorded authenticated ciphertext
// with the root observer's exact same-generation proof of the previously approved
// child no longer being in the slot. It never grants roster or media access.
type LocalStickyDeparture struct {
	local LocalStickyReplacement
}

// SealForRetiredFeed binds one prior locally owned child; the reduced room
// observer must have independently observed its withdrawal before this call.
func (w *LocalStickyWithdrawal) SealForRetiredFeed(r *admission.GroupRetirement, peer admission.Peer, now time.Time) (*LocalStickyDeparture, error) {
	if w == nil || r == nil || w.lease == nil || !w.lease.Live() || w.local.current == nil || !w.local.current() ||
		w.local.owner.User != peer.User || w.local.owner.Device != peer.Device || w.local.owner.Member != peer.Member || peer.JoinMS != 0 ||
		!now.Before(w.local.fresh.expires) || !r.HasExactDepartedPeer(w.local.owner.Room, w.local.owner.Slot, peer, now) {
		return nil, ErrRoomViewUnavailable
	}
	return &LocalStickyDeparture{local: w.local}, nil
}

func (d *LocalStickyDeparture) present(reader ViewReader, snapshot RoomSnapshot, now time.Time) bool {
	if d == nil || reader.Room != id.RoomID(d.local.owner.Room) || reader.Format != membership.MSC || reader.Slot != d.local.owner.Slot ||
		d.local.current == nil || !d.local.current() {
		return false
	}
	for _, e := range snapshot.Sticky {
		if d.local.envelopeMatches(e, d.local.fresh, now) {
			return true
		}
	}
	return false
}

func (d *LocalStickyDeparture) omits(e *event.Event, now time.Time) bool {
	return d.local.envelopeMatches(e, d.local.fresh, now) || d.local.retiredEnvelope(e, now)
}

// Relevant reports whether the locally certified retirement is still within
// the sticky window and its original exact cleanup authorization is live.
func (d *LocalStickyDeparture) Relevant(now time.Time) bool {
	return d != nil && d.local.current != nil && d.local.current() && now.Before(d.local.fresh.expires)
}
