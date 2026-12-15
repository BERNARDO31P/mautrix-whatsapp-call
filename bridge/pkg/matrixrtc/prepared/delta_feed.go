package prepared

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	maxFeedState  = 256
	maxFeedSticky = 256
	maxFeedBytes  = 4 * 1024 * 1024
)

type feedEvent struct {
	raw       json.RawMessage
	expires   time.Time
	kind      string
	author    string
	timestamp int64
	key       *string
	eventID   string
	content   json.RawMessage
	sticky    bool
}

type DeltaFeed struct {
	mu                         sync.Mutex
	epoch, revision            uint64
	room                       id.RoomID
	own                        id.UserID
	memberUsers                []string
	memberSet                  map[string]bool
	position                   string
	live, observedSticky, dead bool
	running                    bool
	observedAt                 time.Time
	state                      map[[2]string]feedEvent
	sticky                     map[string]feedEvent
	controls                   []storedRoomControl
	controlFloor               uint64
	controlBytes               int
}

// NewDeltaFeed creates a new local subscription epoch. The upstream
// homeserver's roster completeness is not inferred by this accumulator.
func NewDeltaFeed(room id.RoomID, own id.UserID, epoch uint64) (*DeltaFeed, error) {
	return NewDeltaFeedForMembers(room, own, epoch, nil)
}

// NewDeltaFeedForMembers ties the exact joined-room member selectors to
// the feed's lifetime. Additional user IDs never get added mid-epoch.
func NewDeltaFeedForMembers(room id.RoomID, own id.UserID, epoch uint64, users []string) (*DeltaFeed, error) {
	if !strings.HasPrefix(string(room), "!") || len(room) < 2 || !strings.HasPrefix(string(own), "@") || len(own) < 2 || epoch == 0 {
		return nil, ErrRoomViewUnavailable
	}
	names, e := focus.CanonicalRoomMembers(users)
	if e != nil {
		return nil, errors.Join(ErrRoomViewUnavailable, e)
	}
	memberSet := map[string]bool{string(own): true}
	wanted := make([]string, 0, len(names))
	for _, u := range names {
		if u != string(own) {
			memberSet[u] = true
			wanted = append(wanted, u)
		}
	}
	return &DeltaFeed{epoch: epoch, room: room, own: own, memberUsers: wanted, memberSet: memberSet, state: map[[2]string]feedEvent{}, sticky: map[string]feedEvent{}}, nil
}

func parseFeedEvent(room id.RoomID, raw json.RawMessage) (feedEvent, error) {
	if len(raw) == 0 || len(raw) > 256*1024 {
		return feedEvent{}, ErrRoomViewUnavailable
	}
	var header struct {
		Room    id.RoomID       `json:"room_id"`
		Event   string          `json:"event_id"`
		Source  string          `json:"sender"`
		Kind    string          `json:"type"`
		Key     *string         `json:"state_key"`
		Stamp   int64           `json:"origin_server_ts"`
		Content json.RawMessage `json:"content"`
		Stable  *struct {
			Duration uint64 `json:"duration_ms"`
		} `json:"sticky"`
		Compat *struct {
			Duration uint64 `json:"duration_ms"`
		} `json:"msc4354_sticky"`
	}
	if strictjson.Decode(raw, &header, false) != nil || header.Room != "" && header.Room != room || !strings.HasPrefix(header.Event, "$") ||
		!strings.HasPrefix(header.Source, "@") || header.Kind == "" || header.Stamp <= 0 ||
		!bytes.HasPrefix(bytes.TrimSpace(header.Content), []byte("{")) {
		return feedEvent{}, ErrRoomViewUnavailable
	}
	stored := feedEvent{raw: bytes.Clone(raw), eventID: header.Event, kind: header.Kind, author: header.Source, timestamp: header.Stamp, key: header.Key, content: header.Content}
	if header.Stable != nil || header.Compat != nil {
		if header.Key != nil {
			return feedEvent{}, ErrRoomViewUnavailable
		}
		var duration uint64
		if header.Stable != nil {
			duration = header.Stable.Duration
		}
		if header.Compat != nil {
			if header.Stable != nil && duration != header.Compat.Duration {
				return feedEvent{}, ErrRoomViewUnavailable
			}
			duration = header.Compat.Duration
		}
		if duration == 0 {
			return feedEvent{}, ErrRoomViewUnavailable
		}
		stored.sticky = true
		stored.expires = time.UnixMilli(header.Stamp).Add(time.Duration(min(duration, 3_600_000)) * time.Millisecond)
	}
	return stored, nil
}

func (f *DeltaFeed) stateWanted(kind, key string) bool {
	switch kind {
	case "m.room.member":
		return f.memberSet[key]
	case "m.room.encryption":
		return key == ""
	case "m.rtc.slot", "org.matrix.msc4143.rtc.slot", membership.LegacyMember, membership.LegacyMemberStable:
		return true
	default:
		return false
	}
}

func selectedMembership(content []byte) (string, error) {
	var body struct {
		Membership string `json:"membership"`
	}
	if len(content) == 0 || strictjson.Decode(content, &body, false) != nil {
		return "", ErrRoomViewUnavailable
	}
	switch body.Membership {
	case "join", "invite", "leave", "ban", "knock":
		return body.Membership, nil
	default:
		return "", ErrRoomViewUnavailable
	}
}

func (f *DeltaFeed) breakFeed() error {
	if !f.dead && f.revision < ^uint64(0) {
		f.revision++
	}
	f.dead = true
	f.live = false
	clear(f.state)
	clear(f.sticky)
	clear(f.controls)
	f.controls = nil
	f.controlBytes = 0
	return ErrRoomViewUnavailable
}

func (f *DeltaFeed) Interrupt() {
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = f.breakFeed()
}

// Apply takes the exact issued cursor and a single validated room delta. The
// latest required state is applied atomically. The timeline never overwrites
// required_state with historical initial events.
func (f *DeltaFeed) Apply(issued string, delta focus.RoomDelta, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead || issued != f.position || delta.Position == "" || len(delta.Position) > 4096 || at.IsZero() ||
		(!f.observedAt.IsZero() && at.Before(f.observedAt)) {
		return f.breakFeed()
	}
	first := f.revision == 0
	if !first && (delta.Initial || delta.Limited || at.Sub(f.observedAt) >= maxViewAge) ||
		first && (!delta.RoomPresent || !delta.Initial || issued != "") {
		return f.breakFeed()
	}
	// A limited initial timeline is historical, not a gap between our
	// locally committed positions. It does not grant sticky coverage.
	state, sticky := maps.Clone(f.state), maps.Clone(f.sticky)
	for key, p := range sticky {
		if !at.Before(p.expires) {
			delete(sticky, key)
		}
	}
	populated := map[[2]string]bool{}
	observedSticky := f.observedSticky || delta.StickySectionPresent
	addSticky := func(p feedEvent) error {
		if !p.sticky {
			return ErrRoomViewUnavailable
		}
		observedSticky = true
		if !at.Before(p.expires) {
			return nil
		}
		if old, ok := sticky[p.eventID]; ok && (old.author != p.author || old.kind != p.kind || old.timestamp != p.timestamp || old.expires != p.expires || !bytes.Equal(old.content, p.content)) {
			return ErrRoomViewUnavailable
		}
		sticky[p.eventID] = p
		return nil
	}
	for _, blob := range delta.State {
		p, err := parseFeedEvent(f.room, blob)
		if err != nil || p.key == nil || p.sticky {
			return f.breakFeed()
		}
		key := [2]string{p.kind, *p.key}
		if !f.stateWanted(key[0], key[1]) {
			continue
		}
		if populated[key] {
			return f.breakFeed()
		}
		if p.kind == "m.room.member" {
			if _, e := selectedMembership(p.content); e != nil {
				return f.breakFeed()
			}
		}
		populated[key] = true
		state[key] = p
	}
	for _, blob := range delta.Timeline {
		p, err := parseFeedEvent(f.room, blob)
		if err != nil {
			return f.breakFeed()
		}
		if !first && p.key == nil && (p.kind == event.EventEncrypted.Type || declineWireType(p.kind)) {
			if err = f.keepControl(p); err != nil {
				return f.breakFeed()
			}
		}
		if p.sticky {
			if err = addSticky(p); err != nil {
				return f.breakFeed()
			}
		} else if !first && p.key != nil && f.stateWanted(p.kind, *p.key) && !populated[[2]string{p.kind, *p.key}] {
			// A relevant delta missing from required state is not safe to apply as
			// the final current state of the room.
			return f.breakFeed()
		}
	}
	for _, blob := range delta.Sticky {
		p, err := parseFeedEvent(f.room, blob)
		if err != nil || addSticky(p) != nil {
			return f.breakFeed()
		}
		if !first && p.key == nil && (p.kind == event.EventEncrypted.Type || declineWireType(p.kind)) {
			if err = f.keepControl(p); err != nil {
				return f.breakFeed()
			}
		}
	}
	own := state[[2]string{"m.room.member", string(f.own)}]
	if value, e := selectedMembership(own.content); e != nil || value != "join" {
		return f.breakFeed()
	}
	if len(state) > maxFeedState || len(sticky) > maxFeedSticky {
		return f.breakFeed()
	}
	count := 0
	for _, p := range state {
		count += len(p.raw)
	}
	for _, p := range sticky {
		count += len(p.raw)
	}
	if count > maxFeedBytes || f.revision == ^uint64(0) {
		return f.breakFeed()
	}
	f.state, f.sticky = state, sticky
	f.revision++
	f.position, f.observedAt, f.live, f.observedSticky = delta.Position, at, true, observedSticky
	return nil
}

func (f *DeltaFeed) typed(p feedEvent) (*event.Event, error) {
	var ev event.Event
	if err := json.Unmarshal(p.raw, &ev); err != nil {
		return nil, ErrRoomViewUnavailable
	}
	ev.RoomID = f.room
	if p.sticky && ev.Sticky == nil {
		ev.Sticky = &event.Sticky{Duration: jsontime.Milliseconds{Duration: p.expires.Sub(time.UnixMilli(ev.Timestamp))}}
	}
	return &ev, nil
}

// Snapshot exposes only the observed view with a separately supplied local
// crypto/subscription continuity witness. A successful page, a quiet room
// or agreement between projections never establishes remote completeness.
func (f *DeltaFeed) Snapshot(at time.Time, localFeedWitness bool) (RoomSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	result := RoomSnapshot{Room: f.room, Epoch: f.epoch, Revision: f.revision, ObservedAt: f.observedAt}
	// Inspecting readiness while the first request is pending does not
	// prove transport failure. It never grants admission, but must not
	// irreversibly burn an otherwise healthy generation before its reply.
	if f.revision == 0 && !f.live && !f.dead {
		return result, ErrRoomViewUnavailable
	}
	if !f.live || f.dead || !localFeedWitness || at.Before(f.observedAt) || at.Sub(f.observedAt) >= maxViewAge {
		_ = f.breakFeed()
		result.Interrupted = true
		result.Revision = f.revision
		return result, ErrRoomViewUnavailable
	}
	result.RoomJoined, result.StateLive = true, true
	result.StickyLive = f.observedSticky
	result.JoinedUsers = make(map[string]bool, len(f.memberSet))
	for key, item := range f.state {
		decoded, err := f.typed(item)
		if err != nil {
			return RoomSnapshot{}, err
		}
		switch key[0] {
		case "m.room.member":
			if value, e := selectedMembership(item.content); e != nil {
				return RoomSnapshot{}, e
			} else if value == "join" {
				result.JoinedUsers[key[1]] = true
			}
		case "m.room.encryption":
			result.Encryption = decoded
		case "m.rtc.slot", "org.matrix.msc4143.rtc.slot":
			result.SlotEvents = append(result.SlotEvents, decoded)
		case membership.LegacyMember, membership.LegacyMemberStable:
			result.LegacyState = append(result.LegacyState, decoded)
		}
	}
	for _, item := range f.sticky {
		if !at.Before(item.expires) {
			continue
		}
		decoded, err := f.typed(item)
		if err != nil {
			return RoomSnapshot{}, err
		}
		result.Sticky = append(result.Sticky, decoded)
	}
	if !result.StickyLive || result.Encryption == nil {
		return result, errors.Join(ErrRoomViewUnavailable, ErrStickyUnknown)
	}
	return result, nil
}
