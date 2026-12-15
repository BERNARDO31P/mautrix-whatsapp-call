// Package mediakey handles a MatrixRTC media-key wire message after the host's
// actual Olm decryption and current-membership checks. It never supplies them.
package mediakey

import (
	"bytes"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

const (
	stableType    = "m.rtc.encryption_key"
	compatType    = "io.element.call.encryption_keys"
	maxEnvelope   = 16 * 1024
	maxEncodedKey = 4096
	Slots         = 256
	keySize       = 16
)

var ErrIneligible = errors.New("MatrixRTC media key does not match the active authenticated participation")

// Binding is a commitment from the call owner after checking the active
// membership and verifying the device. JoinEpoch is issued by the owner, not
// read from Matrix content. This type alone is not a verification mechanism.
type Binding struct {
	Room, Slot, User, Device, Member string
	Format                           membership.Format
	JoinEpoch                        uint64
	LegacyJoinedMS                   uint64
	// Require a decrypted stable membership. Legacy may have a claimed
	// membership device, but its media-key message still must be authenticated.
	DeviceKind membership.DeviceKind
}

func validID(s string) bool {
	return s != "" && len(s) <= 1024 && utf8.ValidString(s) &&
		!hasSpace(s)
}

func hasSpace(s string) bool {
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return true
		}
	}
	return false
}

func (b Binding) valid() bool {
	return b.JoinEpoch != 0 && validID(b.Room) && validID(b.Slot) && validID(b.User) && validID(b.Device) && validID(b.Member) &&
		(b.Format == membership.MSC && b.DeviceKind == membership.Decrypted ||
			b.Format == membership.RoomState && (b.DeviceKind == membership.Decrypted || b.DeviceKind == membership.Claimed))
}

// Receipt provenance comes from the Olm/device-verification layer and the
// local feed generation. It must never be filled from event JSON.
type Receipt struct {
	Type, Sender, Device string
	Encrypted, Confirmed bool
	JoinEpoch            uint64
	// Sequence orders completion of decoding within this membership.
	// It is stamped by the host at receipt, not taken from the wire.
	Sequence uint64
}

type Inbound struct {
	binding  Binding
	index    uint8
	key      [keySize]byte
	sequence uint64
}

func (k Inbound) Index() uint8     { return k.index }
func (k Inbound) String() string   { return "MatrixRTC inbound key (redacted)" }
func (k Inbound) GoString() string { return k.String() }

type entry struct {
	Index   *uint8 `json:"index"`
	Encoded string `json:"key"`
}

type envelope struct {
	Room         string `json:"room_id"`
	MemberID     string `json:"member_id"`
	LegacyMember struct {
		ID string `json:"id"`
	} `json:"member"`
	MediaKey   *entry          `json:"media_key"`
	LegacyKeys json.RawMessage `json:"keys"`
	SentMS     uint64          `json:"sent_ts"`
	Call       *string         `json:"call_id"`
	Session    *struct {
		Application string `json:"application"`
		Call        string `json:"call_id"`
		Scope       string `json:"scope"`
	} `json:"session"`
}

func parseLegacyKeys(raw json.RawMessage) (entry, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return entry{}, ErrIneligible
	}
	if raw[0] != '[' {
		var key entry
		if err := strictjson.Decode(raw, &key, false); err != nil || !validEntry(key) {
			return entry{}, ErrIneligible
		}
		return key, nil
	}
	var entries []entry
	if err := strictjson.Decode(raw, &entries, false); err != nil || len(entries) == 0 || len(entries) > Slots {
		return entry{}, ErrIneligible
	}
	var indices [Slots]*entry
	for i := range entries {
		key := &entries[i]
		if !validEntry(*key) {
			return entry{}, ErrIneligible
		}
		index := *key.Index
		if indices[index] != nil && indices[index].Encoded != key.Encoded {
			return entry{}, ErrIneligible
		}
		indices[index] = key
	}
	// An index within 127 forward steps of every offered index is the
	// unique newest under the legacy rolling-byte comparison.
	var newest *entry
	for index, key := range indices {
		if key == nil {
			continue
		}
		add := true
		for other, previous := range indices {
			if previous != nil && uint8(index-other) >= 128 {
				add = false
				break
			}
		}
		if add {
			if newest != nil {
				return entry{}, ErrIneligible
			}
			newest = key
		}
	}
	if newest == nil {
		return entry{}, ErrIneligible
	}
	return *newest, nil
}

func validEntry(e entry) bool {
	return e.Index != nil && len(e.Encoded) > 0 && len(e.Encoded) <= maxEncodedKey && !hasSpace(e.Encoded)
}

func DecodeInbound(b Binding, r Receipt, raw []byte) (Inbound, error) {
	if !b.valid() || len(raw) > maxEnvelope || !r.Encrypted || !r.Confirmed || r.Sequence == 0 ||
		r.Sender != b.User || r.Device != b.Device || r.JoinEpoch != b.JoinEpoch ||
		(r.Type != stableType && r.Type != compatType) {
		return Inbound{}, ErrIneligible
	}
	var body envelope
	if err := strictjson.Decode(raw, &body, false); err != nil || body.Room != b.Room {
		return Inbound{}, ErrIneligible
	}
	var e entry
	minLen := 32
	if b.Format == membership.MSC {
		if body.MemberID != b.Member || body.MediaKey == nil || !validEntry(*body.MediaKey) || body.LegacyKeys != nil {
			return Inbound{}, ErrIneligible
		}
		e = *body.MediaKey
	} else {
		// The legacy state membership maps to the decrypted user/device
		// pair. The content's device or per-session UUID is not an identity
		// and must never override that mapping.
		if b.Member != IdentityLegacy(r.Sender, r.Device) || body.MediaKey != nil || !validLegacyScope(b, body) {
			return Inbound{}, ErrIneligible
		}
		var err error
		e, err = parseLegacyKeys(body.LegacyKeys)
		if err != nil {
			return Inbound{}, err
		}
		minLen = 16
	}
	decoded, err := base64.RawStdEncoding.Strict().DecodeString(e.Encoded)
	if err != nil {
		clear(decoded)
		decoded, err = base64.StdEncoding.Strict().DecodeString(e.Encoded)
	}
	defer clear(decoded)
	if err != nil || len(decoded) < minLen {
		return Inbound{}, ErrIneligible
	}
	key, err := derive(decoded)
	if err != nil {
		return Inbound{}, err
	}
	return Inbound{binding: b, index: *e.Index, key: key, sequence: r.Sequence}, nil
}

func validLegacyScope(b Binding, body envelope) bool {
	call, ok := strings.CutPrefix(b.Slot, "m.call#")
	if !ok || call == "" {
		return b.LegacyJoinedMS == 0
	} // shape-only pending validation
	if call == "room" || call == "ROOM" {
		call = ""
	}
	if body.Call != nil && *body.Call != call {
		return false
	}
	if body.Session != nil && (body.Session.Call != call || body.Session.Application != "m.call" || body.Session.Scope != "m.room") {
		return false
	}
	if call != "" && body.Call == nil && body.Session == nil {
		return false
	}
	return b.LegacyJoinedMS == 0 || body.SentMS >= b.LegacyJoinedMS
}

func derive(material []byte) ([keySize]byte, error) {
	var out [keySize]byte
	raw, err := hkdf.Key(sha256.New, material, []byte("LKFrameEncryptionKey"), string(make([]byte, 128)), keySize)
	if err != nil {
		return out, errors.New("MatrixRTC key derivation failed")
	}
	copy(out[:], raw)
	clear(raw)
	return out, nil
}

// Clear discards this copy of an uninstalled inbound key. An already
// installed key is separately owned and retired by its call scope.
func (k *Inbound) Clear() {
	if k == nil {
		return
	}
	clear(k.key[:])
	*k = Inbound{}
}

// PendingEnvelopeValid checks only authenticated wire shape and exact room
// while a call-specific route has not been installed. No resulting binding
// or key escapes. It must never substitute for DecodeInbound with real proof.
func PendingEnvelopeValid(room, sender, device, kind string, raw []byte) bool {
	if len(raw) > maxEnvelope {
		return false
	}
	var body envelope
	if strictjson.Decode(raw, &body, false) != nil || body.Room != room {
		return false
	}
	binding := Binding{Room: room, Slot: "pending", User: sender, Device: device, JoinEpoch: 1}
	if body.MediaKey != nil {
		binding.Format, binding.DeviceKind, binding.Member = membership.MSC, membership.Decrypted, body.MemberID
	} else {
		if kind != compatType {
			return false
		}
		binding.Format, binding.DeviceKind, binding.Member = membership.RoomState, membership.Claimed, IdentityLegacy(sender, device)
	}
	k, e := DecodeInbound(binding, Receipt{Type: kind, Sender: sender, Device: device, JoinEpoch: 1, Sequence: 1,
		Encrypted: true, Confirmed: true}, raw)
	k.Clear()
	return e == nil
}
