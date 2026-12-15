// Package membership projects MatrixRTC protocol dialects into participation
// candidates. A projection is not a complete roster, a device trust decision,
// or an authorization to use a participant's media keys.
package membership

import (
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strings"
)

type Format uint8

const (
	MSC Format = iota + 1
	RoomState
)

const (
	StableMember       = "m.rtc.member"
	UnstableMember     = "org.matrix.msc4143.rtc.member"
	LegacyMember       = "org.matrix.msc3401.call.member"
	LegacyMemberStable = "m.call.member"
	defaultTTL         = 4 * 60 * 60 * 1000
)

type DeviceKind uint8

const (
	NoDevice DeviceKind = iota
	Claimed
	Decrypted
)

// Provenance is supplied by the host after Matrix decryption, never read from
// protocol event content. A decrypted event can still be unattributed.
type Provenance struct {
	Encrypted bool
	Device    string
}

type WireEvent struct {
	Room, Sender, ID, Type string
	StateKey               *string
	ServerMS               uint64
	Content                json.RawMessage
}

// Sticky is an event from the host's live sticky view. The host has to
// enforce Matrix stickiness/expiry independently of the content object.
type Sticky struct {
	Event  WireEvent
	Origin Provenance
}

type Candidate struct {
	Room, Slot, Sender, EventID, MemberID, StickyKey string
	Device, Application                              string
	DeviceKind                                       DeviceKind
	Left                                             bool
	JoinedAtMS                                       uint64
	ObservedAtMS                                     uint64
	// Only legacy room-state translations carry expiry here. Sticky events
	// expire according to the host-provided live view, not claimed content.
	ExpiresMS    uint64
	Intent       json.RawMessage
	Published    []json.RawMessage
	CanSubscribe []string
}

// callIntent follows MSC4196: absent/null stable values fall back to legacy;
// malformed or unknown stable values are not replaced by legacy.
func callIntent(application map[string]json.RawMessage) json.RawMessage {
	stable := application["intent"]
	if len(stable) != 0 && !bytes.Equal(bytes.TrimSpace(stable), []byte("null")) {
		return clone(stable)
	}
	return clone(application["m.call.intent"])
}

func (m Candidate) Identity() Identity {
	return Identity{m.Room, m.Slot, m.Sender, m.StickyKey}
}

type Identity struct{ Room, Slot, Sender, StickyKey string }

var ErrUnscopedLeave = errors.New("legacy sticky leave lacks a slot; replace from the Matrix view instead of inferring a target")
var ErrInvalidMembership = errors.New("invalid MatrixRTC membership")

func object(raw json.RawMessage) (map[string]json.RawMessage, error) {
	var out map[string]json.RawMessage
	if len(raw) > 256*1024 || strictjson.Decode(raw, &out, false) != nil || out == nil {
		return nil, ErrInvalidMembership
	}
	return out, nil
}

func text(raw json.RawMessage) string {
	var s string
	_ = json.Unmarshal(raw, &s)
	return s
}

func valueUint(raw json.RawMessage) (uint64, bool) {
	var value *uint64
	err := json.Unmarshal(raw, &value)
	if err != nil || value == nil {
		return 0, false
	}
	return *value, true
}

func clone(raw json.RawMessage) json.RawMessage { return bytes.Clone(raw) }

func stickyKey(content map[string]json.RawMessage) (string, bool) {
	stable, hasS := content["sticky_key"]
	unstable, hasU := content["msc4354_sticky_key"]
	s, u := text(stable), text(unstable)
	if (hasS && s == "") || (hasU && u == "") || (hasS && hasU && s != u) {
		return "", false
	}
	if hasS {
		return s, true
	}
	return u, hasU
}

func fieldObject(content map[string]json.RawMessage, key string) (map[string]json.RawMessage, error) {
	raw, present := content[key]
	if !present {
		return nil, nil
	}
	return object(raw)
}

func decodeArray(raw json.RawMessage) ([]json.RawMessage, bool) {
	var array []json.RawMessage
	err := json.Unmarshal(raw, &array)
	return array, err == nil && array != nil
}

func transportNames(entries []json.RawMessage) []string {
	var out []string
	seen := map[string]struct{}{}
	for _, raw := range entries {
		entry, err := object(raw)
		if err != nil {
			continue
		}
		name := text(entry["type"])
		if name == "" {
			continue
		}
		if _, exists := seen[name]; !exists {
			seen[name] = struct{}{}
			out = append(out, name)
		}
	}
	return out
}

func validHeader(room string, e WireEvent) bool {
	return room != "" && e.Room == room && e.ID != "" && strings.HasPrefix(e.Sender, "@") && len(e.Sender) <= 512
}

// NormalizeSticky keeps strict MSC and the Element Call compatibility
// spelling separate. A legacy claim may be retained for further checking but
// never upgraded to proof of a decrypted device.
func NormalizeSticky(format Format, room string, item Sticky) (Candidate, error) {
	e := item.Event
	if (format != MSC && format != RoomState) || !validHeader(room, e) || e.StateKey != nil ||
		(e.Type != StableMember && e.Type != UnstableMember) || (!item.Origin.Encrypted && item.Origin.Device != "") {
		return Candidate{}, ErrInvalidMembership
	}
	fields, err := object(e.Content)
	if err != nil {
		return Candidate{}, err
	}
	key, ok := stickyKey(fields)
	if !ok {
		return Candidate{}, ErrInvalidMembership
	}
	slot := text(fields["slot_id"])
	if slot == "" {
		if format == RoomState && fields["slot_id"] == nil {
			return Candidate{}, ErrUnscopedLeave
		}
		return Candidate{}, ErrInvalidMembership
	}
	if format == RoomState && strings.HasSuffix(slot, "#ROOM") {
		slot = strings.TrimSuffix(slot, "#ROOM") + "#room"
	}
	member, err := fieldObject(fields, "member")
	if err != nil {
		return Candidate{}, err
	}
	app, err := fieldObject(fields, "application")
	if err != nil {
		return Candidate{}, err
	}
	m := Candidate{Room: room, Slot: slot, Sender: e.Sender, EventID: e.ID, MemberID: text(member["id"]), StickyKey: key,
		Application: text(app["type"]), Intent: callIntent(app)}
	if item.Origin.Encrypted && item.Origin.Device != "" {
		m.Device, m.DeviceKind = item.Origin.Device, Decrypted
	} else if format == RoomState && text(member["device_id"]) != "" {
		m.Device, m.DeviceKind = text(member["device_id"]), Claimed
	}
	action := text(member["membership"])
	if format == RoomState && member["membership"] == nil && m.MemberID != "" && m.Application != "" {
		action = "join"
	}
	switch action {
	case "leave", "":
		m.Left = true
		if m.MemberID != "" && m.MemberID != key {
			return Candidate{}, ErrInvalidMembership
		}
		return m, nil
	case "join":
		if m.MemberID != key || m.Application == "" || !strings.HasPrefix(slot, m.Application+"#") {
			return Candidate{}, ErrInvalidMembership
		}
	default:
		return Candidate{}, ErrInvalidMembership
	}
	// The event timestamp may advance on a refresh. It is not the join
	// generation. MSC uses the fresh member ID. The compatibility dialect
	// carries a generation only when its join timestamp is supplied.
	m.ObservedAtMS = e.ServerMS
	if format == RoomState {
		if created, ok := valueUint(fields["created_ts"]); ok && e.ServerMS != 0 {
			m.JoinedAtMS = min(created, e.ServerMS)
		}
	}
	if fields["transports"] != nil {
		tr, err := fieldObject(fields, "transports")
		if err != nil {
			return Candidate{}, err
		}
		if raw := tr["published"]; raw != nil {
			var ok bool
			if m.Published, ok = decodeArray(raw); !ok {
				return Candidate{}, ErrInvalidMembership
			}
		}
		if raw := tr["can_subscribe"]; raw != nil && (json.Unmarshal(raw, &m.CanSubscribe) != nil || m.CanSubscribe == nil) {
			return Candidate{}, ErrInvalidMembership
		}
	} else if format == RoomState {
		m.Published, _ = decodeArray(fields["rtc_transports"])
		m.CanSubscribe = transportNames(m.Published)
	}
	return m, nil
}

type legacyCandidate struct {
	Candidate
	stateKey string
	focus    json.RawMessage
	ownFocus bool
}

func fromLegacy(room string, e WireEvent, nowMS uint64) (legacyCandidate, bool) {
	if !validHeader(room, e) || (e.Type != LegacyMember && e.Type != LegacyMemberStable) || e.StateKey == nil || e.ServerMS == 0 {
		return legacyCandidate{}, false
	}
	content, err := object(e.Content)
	if err != nil || len(content) == 0 || content["memberships"] != nil {
		return legacyCandidate{}, false
	}
	app, device := text(content["application"]), text(content["device_id"])
	if app == "" || device == "" {
		return legacyCandidate{}, false
	}
	joined := e.ServerMS
	if stated, ok := valueUint(content["created_ts"]); ok && stated < joined {
		joined = stated
	}
	ttl, ok := valueUint(content["expires"])
	if !ok {
		ttl = defaultTTL
	}
	expires := uint64(math.MaxUint64)
	if ttl <= math.MaxUint64-joined {
		expires = joined + ttl
	}
	if expires <= nowMS {
		return legacyCandidate{}, false
	}
	call := text(content["call_id"])
	if call == "" || (app == "m.call" && call == "ROOM") {
		call = "room"
	}
	member := text(content["membershipID"])
	if member == "" {
		member = e.Sender + ":" + device
	}
	parsed := legacyCandidate{Candidate: Candidate{Room: room, Slot: app + "#" + call, Sender: e.Sender, EventID: e.ID,
		MemberID: member, StickyKey: member, Device: device, DeviceKind: Claimed, Application: app, JoinedAtMS: joined, ObservedAtMS: e.ServerMS,
		ExpiresMS: expires, Intent: clone(content["m.call.intent"])}, stateKey: *e.StateKey}
	if foci, ok := decodeArray(content["foci_preferred"]); ok && len(foci) > 0 {
		parsed.focus = foci[0]
	}
	if active, err := object(content["focus_active"]); err == nil && text(active["focus_selection"]) == "multi_sfu" {
		parsed.ownFocus = true
	}
	return parsed, true
}

// NormalizeLegacyState uses one snapshot clock reading. Per-slot focus
// selection considers only live candidates, and never mixes different slots.
func NormalizeLegacyState(room string, events []WireEvent, nowMS uint64) []Candidate {
	all := make([]legacyCandidate, 0, len(events))
	oldest := make(map[string]int)
	for _, e := range events {
		member, ok := fromLegacy(room, e, nowMS)
		if !ok {
			continue
		}
		i, found := oldest[member.Slot]
		if !found || member.JoinedAtMS < all[i].JoinedAtMS ||
			member.JoinedAtMS == all[i].JoinedAtMS && member.stateKey < all[i].stateKey {
			oldest[member.Slot] = len(all)
		}
		all = append(all, member)
	}
	out := make([]Candidate, 0, len(all))
	for _, member := range all {
		chosen := member.focus
		inherited := all[oldest[member.Slot]].focus
		if (!member.ownFocus || chosen == nil) && inherited != nil {
			chosen = inherited
		}
		if chosen != nil {
			member.Published = []json.RawMessage{clone(chosen)}
			member.CanSubscribe = transportNames(member.Published)
		}
		out = append(out, member.Candidate)
	}
	return out
}

// MergePublishedCandidates is precedence within one input view only. It
// makes no promise that either feed is authoritative, complete, or current.
func MergePublishedCandidates(format Format, room string, sticky []Candidate, state []Candidate) ([]Candidate, error) {
	if format != MSC && format != RoomState {
		return nil, ErrInvalidMembership
	}
	out := make([]Candidate, 0, len(sticky)+len(state))
	seen := make(map[Identity]struct{}, len(sticky))
	for _, m := range sticky {
		if m.Room != room || m.Slot == "" || m.Sender == "" || m.StickyKey == "" {
			return nil, ErrInvalidMembership
		}
		id := m.Identity()
		if _, exists := seen[id]; exists {
			return nil, errors.New("ambiguous current sticky membership")
		}
		seen[id] = struct{}{}
		if !m.Left {
			out = append(out, m)
		}
	}
	if format == MSC {
		return out, nil
	}
	stateSeen := make(map[Identity]struct{}, len(state))
	for _, m := range state {
		if m.Room != room || m.Slot == "" || m.Sender == "" || m.StickyKey == "" || m.DeviceKind != Claimed || m.Left {
			return nil, ErrInvalidMembership
		}
		id := m.Identity()
		if _, exists := stateSeen[id]; exists {
			return nil, errors.New("ambiguous current room-state membership")
		}
		stateSeen[id] = struct{}{}
		if _, promoted := seen[id]; !promoted {
			out = append(out, m)
		}
	}
	return out, nil
}
