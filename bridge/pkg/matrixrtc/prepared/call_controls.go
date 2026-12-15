package prepared

import (
	"bytes"
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var ErrRoomControlGap = errors.New("MatrixRTC bounded control view has a gap")
var ErrCallControlUntrusted = errors.New("MatrixRTC call control did not authenticate the exact invited device")

const (
	maxRoomControls = 64
	maxControlBytes = 1024 * 1024
)

type storedRoomControl struct {
	item     feedEvent
	revision uint64
}

// ObservedRoomControl comes only from a live room subscription, never
// inferred from an arbitrary on-disk state dump or an initial history page.
type ObservedRoomControl struct {
	evt             *event.Event
	epoch, revision uint64
}

func (o ObservedRoomControl) EncryptedFrom(user string) bool {
	return o.evt != nil && string(o.evt.Sender) == user && o.evt.Type.Type == event.EventEncrypted.Type
}

func declineWireType(s string) bool {
	return s == "m.rtc.decline" || s == "org.matrix.msc4310.rtc.decline"
}

func (f *DeltaFeed) keepControl(p feedEvent) error {
	for _, old := range f.controls {
		b := old.item
		if b.eventID != p.eventID {
			continue
		}
		if b.author != p.author || b.kind != p.kind || b.timestamp != p.timestamp || !bytes.Equal(b.content, p.content) {
			return ErrRoomControlGap
		}
		return nil
	}
	for len(f.controls) > 0 && (len(f.controls) >= maxRoomControls || f.controlBytes+len(p.raw) > maxControlBytes) {
		old := f.controls[0]
		f.controlBytes -= len(old.item.raw)
		f.controlFloor = max(old.revision, f.controlFloor)
		f.controls[0] = storedRoomControl{}
		f.controls = f.controls[1:]
	}
	f.controlBytes += len(p.raw)
	f.controls = append(f.controls, storedRoomControl{p, f.revision + 1})
	return nil
}

// ControlsAfter returns the bounded locally received event range. Nothing
// about success certifies a homeserver delivered all possible controls.
func (f *DeltaFeed) ControlsAfter(now time.Time, revision uint64, independentWitness bool) ([]ObservedRoomControl, uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead || !f.live || !independentWitness || now.Before(f.observedAt) || now.Sub(f.observedAt) >= maxViewAge {
		return nil, f.revision, ErrRoomViewUnavailable
	}
	if revision == 0 || revision < f.controlFloor || revision > f.revision {
		return nil, f.revision, ErrRoomControlGap
	}
	var out []ObservedRoomControl
	for _, c := range f.controls {
		if c.revision <= revision {
			continue
		}
		v, e := f.typed(c.item)
		if e != nil {
			return nil, f.revision, e
		}
		out = append(out, ObservedRoomControl{evt: v, epoch: f.epoch, revision: c.revision})
	}
	return out, f.revision, nil
}

type DirectDeclineScope struct {
	Room         id.RoomID
	Slot         string
	Invitation   id.EventID
	Epoch, Since uint64
	Callee       admission.DeviceProof
	AlsoApproved []admission.DeviceProof
	Matched      func(admission.DeviceProof)
	Deadline     time.Time
	IssuedAt     time.Time
	Current      func() bool
}

// MatchEncryptedDecline recognizes only a direct call's exact MSC4310
// reference from the separately verified callee device. Ordinary room
// messages, the caller's other devices, stale invites and plaintext do
// not count as explicit WhatsApp rejection.
func MatchEncryptedDecline(ctx context.Context, m *crypto.OlmMachine, lease Lease, own Pin, scope DirectDeclineScope, observed ObservedRoomControl, now time.Time) (bool, error) {
	if ctx == nil || ctx.Err() != nil || scope.Invitation == "" || scope.Room == "" || scope.Slot == "" || scope.Current == nil ||
		!scope.Current() || lease == nil || !lease.Live() || now.IsZero() || scope.Deadline.IsZero() || !now.Before(scope.Deadline) ||
		!scope.Callee.Confirmed || scope.Callee.User == "" || scope.Callee.User == own.User || scope.Callee.Device == "" ||
		scope.Callee.SigningKey == ([32]byte{}) || scope.Callee.IdentityKey == ([32]byte{}) || scope.Since == 0 ||
		observed.evt == nil || observed.epoch != scope.Epoch || observed.revision <= scope.Since {
		return false, ErrCallControlUntrusted
	}
	v := observed.evt
	if string(v.Sender) != scope.Callee.User || v.RoomID != scope.Room || v.Type.Type != event.EventEncrypted.Type {
		return false, nil
	}
	if !scope.IssuedAt.IsZero() && time.UnixMilli(v.Timestamp).Before(scope.IssuedAt.Add(-2*time.Second)) {
		return false, nil
	}
	if time.UnixMilli(v.Timestamp).After(now.Add(time.Minute)) {
		return false, ErrCallControlUntrusted
	}
	decrypted, origin, direct, e := openDirectMegolm(ctx, m, lease, own, scope.Room, v)
	if e != nil {
		return false, errors.Join(ErrCallControlUntrusted, e)
	}
	if !declineWireType(decrypted.Type.Type) {
		return false, nil
	}
	approved := func(p admission.DeviceProof) bool {
		return p.Confirmed && p.User == scope.Callee.User && origin.Device == p.Device &&
			wireKey(direct.signing.String(), p.SigningKey) && wireKey(direct.identity.String(), p.IdentityKey)
	}
	witness := scope.Callee
	if !approved(witness) {
		witness = admission.DeviceProof{}
		for _, p := range scope.AlsoApproved {
			if approved(p) {
				witness = p
				break
			}
		}
		if !witness.Confirmed {
			return false, ErrCallControlUntrusted
		}
	}
	raw, e := strictContent(decrypted)
	if e != nil {
		return false, ErrCallControlUntrusted
	}
	var body struct {
		Slot           string `json:"slot_id"`
		StableSticky   string `json:"sticky_key"`
		UnstableSticky string `json:"msc4354_sticky_key"`
		Relation       struct {
			Kind  string     `json:"rel_type"`
			Event id.EventID `json:"event_id"`
		} `json:"m.relates_to"`
	}
	if strictjson.Decode(raw, &body, false) != nil {
		return false, ErrCallControlUntrusted
	}
	if body.Slot != "" && body.Slot != scope.Slot || body.Relation.Kind != "m.reference" || body.Relation.Event != scope.Invitation {
		return false, nil
	}
	if decrypted.Type.Type == "m.rtc.decline" && body.StableSticky != string(scope.Invitation) &&
		body.UnstableSticky != string(scope.Invitation) {
		return false, ErrCallControlUntrusted
	}
	if body.StableSticky != "" && body.UnstableSticky != "" && body.StableSticky != body.UnstableSticky {
		return false, ErrCallControlUntrusted
	}
	if !scope.Current() || !lease.Live() || ctx.Err() != nil {
		return false, ErrCallControlUntrusted
	}
	if scope.Matched != nil {
		scope.Matched(witness)
	}
	return true, nil
}
