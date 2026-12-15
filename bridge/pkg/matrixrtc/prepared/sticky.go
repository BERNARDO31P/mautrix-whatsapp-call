package prepared

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var (
	ErrStickyUnknown           = errors.New("cannot establish MatrixRTC sticky event provenance")
	ErrStickyExpired           = errors.New("MatrixRTC sticky event is expired")
	ErrStickyOther             = errors.New("sticky event is not a MatrixRTC membership")
	errStickyRoomKeyNotArrived = errors.New("no direct Megolm key has arrived for this sticky event")
)

type groupOrigin struct {
	signing  id.Ed25519
	identity id.Curve25519
}

func directGroupOrigin(ctx context.Context, machine *crypto.OlmMachine, room id.RoomID, sender id.UserID, session id.SessionID) (groupOrigin, error) {
	stored, err := machine.CryptoStore.GetGroupSession(ctx, room, session)
	if err != nil {
		return groupOrigin{}, err
	}
	if stored == nil {
		return groupOrigin{}, errors.Join(ErrStickyUnknown, errStickyRoomKeyNotArrived)
	}
	if stored.RoomID != room || stored.SourceUser != sender || stored.KeySource != id.KeySourceDirect ||
		len(stored.ForwardingChains) != 0 || stored.IsScheduled || stored.SigningKey == "" || stored.SenderKey == "" {
		return groupOrigin{}, ErrStickyUnknown
	}
	return groupOrigin{stored.SigningKey, stored.SenderKey}, nil
}

func memberType(t event.Type) bool {
	return t.Type == membership.StableMember || t.Type == membership.UnstableMember
}

func strictContent(evt *event.Event) (json.RawMessage, error) {
	raw := evt.Content.VeryRaw
	var object map[string]json.RawMessage
	if len(raw) > 256*1024 || strictjson.Decode(raw, &object, false) != nil || object == nil {
		return nil, ErrStickyUnknown
	}
	return bytes.Clone(raw), nil
}

// openDirectMegolm verifies the same direct, signed sender provenance used
// for RTC membership and explicit call controls. No plaintext fallback.
func openDirectMegolm(ctx context.Context, machine *crypto.OlmMachine, lease Lease, own Pin, room id.RoomID, encrypted *event.Event) (*event.Event, membership.Provenance, groupOrigin, error) {
	if ctx == nil || ctx.Err() != nil || lease == nil || !lease.Live() || encrypted == nil || room == "" || encrypted.RoomID != room ||
		encrypted.StateKey != nil || encrypted.ID == "" || encrypted.Timestamp <= 0 || encrypted.Mautrix.WasEncrypted ||
		encrypted.Type.Type != event.EventEncrypted.Type || !strings.HasPrefix(string(encrypted.Sender), "@") {
		return nil, membership.Provenance{}, groupOrigin{}, ErrStickyUnknown
	}
	if machine == nil || machine.Client == nil || machine.CryptoStore == nil ||
		string(machine.Client.UserID) != own.User || string(machine.Client.DeviceID) != own.Device {
		return nil, membership.Provenance{}, groupOrigin{}, ErrStickyUnknown
	}
	raw, err := strictContent(encrypted)
	if err != nil {
		return nil, membership.Provenance{}, groupOrigin{}, err
	}
	// The supplied SDK event may have already passed through parser hooks.
	// Re-parse actual wire content, not an injected Parsed field.
	var content event.Content
	if err = json.Unmarshal(raw, &content); err != nil {
		return nil, membership.Provenance{}, groupOrigin{}, ErrStickyUnknown
	}
	if err = content.ParseRaw(event.EventEncrypted); err != nil {
		return nil, membership.Provenance{}, groupOrigin{}, ErrStickyUnknown
	}
	inner, ok := content.Parsed.(*event.EncryptedEventContent)
	if !ok || strictjson.Decode(raw, inner, false) != nil || inner.Algorithm != id.AlgorithmMegolmV1 || inner.SessionID == "" {
		return nil, membership.Provenance{}, groupOrigin{}, ErrStickyUnknown
	}
	before, err := directGroupOrigin(ctx, machine, room, encrypted.Sender, inner.SessionID)
	if err != nil {
		return nil, membership.Provenance{}, groupOrigin{}, errors.Join(ErrStickyUnknown, err)
	}
	if inner.SenderKey != "" && inner.SenderKey != before.identity {
		return nil, membership.Provenance{}, groupOrigin{}, ErrStickyUnknown
	}

	copyEvent := *encrypted
	copyEvent.Content = content
	current, err := machine.DecryptMegolmEvent(ctx, &copyEvent)
	if err != nil {
		return nil, membership.Provenance{}, groupOrigin{}, errors.Join(ErrStickyUnknown, err)
	}
	if current == nil || current.ID != encrypted.ID || current.RoomID != room || current.Sender != encrypted.Sender ||
		current.Timestamp != encrypted.Timestamp || current.StateKey != nil || !current.Mautrix.WasEncrypted ||
		current.Mautrix.ForwardedKeys || current.Mautrix.TrustState < id.TrustStateCrossSignedVerified {
		return nil, membership.Provenance{}, groupOrigin{}, ErrStickyUnknown
	}
	after, err := directGroupOrigin(ctx, machine, room, encrypted.Sender, inner.SessionID)
	if err != nil || before != after {
		return nil, membership.Provenance{}, groupOrigin{}, errors.Join(ErrStickyUnknown, err)
	}
	origin := membership.Provenance{}
	source := current.Mautrix.TrustSource
	if source != nil && source.UserID == current.Sender && source.DeviceID != "" && !source.Deleted &&
		source.IdentityKey == before.identity && source.SigningKey == before.signing {
		origin = membership.Provenance{Encrypted: true, Device: string(source.DeviceID)}
	} else if source == nil && string(current.Sender) == own.User && own.Device != "" &&
		wireKey(before.signing.String(), own.Signing) && wireKey(before.identity.String(), own.Identity) {
		origin = membership.Provenance{Encrypted: true, Device: own.Device}
	} else {
		return nil, membership.Provenance{}, groupOrigin{}, ErrStickyUnknown
	}
	if !lease.Live() || ctx.Err() != nil {
		return nil, membership.Provenance{}, groupOrigin{}, ErrStickyUnknown
	}
	return current, origin, after, nil
}

func decodeStickyMember(ctx context.Context, machine *crypto.OlmMachine, lease Lease, own Pin, room id.RoomID, encrypted *event.Event, observedAt time.Time) (membership.Sticky, time.Time, error) {
	if lease == nil || !lease.Live() || encrypted == nil || room == "" || encrypted.RoomID != room ||
		encrypted.StateKey != nil || encrypted.ID == "" || !strings.HasPrefix(string(encrypted.Sender), "@") ||
		encrypted.Timestamp <= 0 || observedAt.IsZero() || encrypted.Mautrix.WasEncrypted {
		return membership.Sticky{}, time.Time{}, ErrStickyUnknown
	}
	if err := ctx.Err(); err != nil {
		return membership.Sticky{}, time.Time{}, err
	}
	duration := encrypted.Sticky.GetDuration()
	if duration <= 0 {
		return membership.Sticky{}, time.Time{}, ErrStickyUnknown
	}
	expires := time.UnixMilli(encrypted.Timestamp).Add(duration)
	if !observedAt.Before(expires) {
		return membership.Sticky{}, time.Time{}, ErrStickyExpired
	}
	if time.UnixMilli(encrypted.Timestamp).After(observedAt.Add(time.Minute)) {
		return membership.Sticky{}, time.Time{}, ErrStickyUnknown
	}

	current := encrypted
	origin := membership.Provenance{}
	if encrypted.Type.Type == event.EventEncrypted.Type {
		var err error
		current, origin, _, err = openDirectMegolm(ctx, machine, lease, own, room, encrypted)
		if err != nil {
			return membership.Sticky{}, time.Time{}, err
		}
	}
	if !memberType(current.Type) {
		return membership.Sticky{}, time.Time{}, ErrStickyOther
	}
	// Compatibility still permits a plaintext sticky claim. It cannot count as
	// an authenticated MSC device; normalization will keep its weaker provenance.
	raw, err := strictContent(current)
	if err != nil {
		return membership.Sticky{}, time.Time{}, err
	}
	if err := ctx.Err(); err != nil {
		return membership.Sticky{}, time.Time{}, err
	}
	if !lease.Live() {
		return membership.Sticky{}, time.Time{}, ErrStickyUnknown
	}
	return membership.Sticky{Event: membership.WireEvent{
		Room: string(room), Sender: string(current.Sender), ID: string(current.ID), Type: current.Type.Type, ServerMS: uint64(current.Timestamp), Content: raw,
	}, Origin: origin}, expires, nil
}

// ProjectStickyMember converts one delivered sticky event into a dialect view.
// The provenance was extracted by the prepared Go Olm machine, not the event.
func ProjectStickyMember(ctx context.Context, machine *crypto.OlmMachine, lease Lease, own Pin, format membership.Format, room id.RoomID, encrypted *event.Event, observedAt time.Time) (membership.Candidate, error) {
	item, _, err := decodeStickyMember(ctx, machine, lease, own, room, encrypted, observedAt)
	if err != nil {
		return membership.Candidate{}, err
	}
	return membership.NormalizeSticky(format, string(room), item)
}
