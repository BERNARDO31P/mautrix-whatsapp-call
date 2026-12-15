package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

const stickyExtension = "org.matrix.msc4354.sticky_events"
const roomSyncMax = 4 * 1024 * 1024

var ErrRoomSync = errors.New("MatrixRTC room sync failed")

// CanonicalRoomMembers accepts only a bounded, independently selected list.
// It never expands a wildcard or aliases another user to $ME.
func CanonicalRoomMembers(users []string) ([]string, error) {
	if len(users) > 34 {
		return nil, ErrRoomSync
	}
	out := slices.Clone(users)
	slices.Sort(out)
	for i, u := range out {
		if !validUser(u) || len(u) > 512 || i > 0 && u == out[i-1] {
			return nil, ErrRoomSync
		}
	}
	return out, nil
}

type RoomSyncRequest struct {
	Connection, Room, Position string
	Timeout                    time.Duration
	StableSync                 bool
	MemberUsers                []string
}

// RoomDelta is a single server response, not a complete snapshot. Required
// state and sticky events are updates; absence never clears a previous entry
// or proves that a server has delivered all events for this room.
type RoomDelta struct {
	Position                                            string
	RoomPresent, Initial, Limited, StickySectionPresent bool
	State, Timeline, Sticky                             []json.RawMessage
}

// ReadRoomDelta requests only the scoped MatrixRTC room on the configured
// homeserver. It does not consume the device's to-device inbox. Device sync
// and commit-before-ack belong to a separately owned crypto loop. StableSync
// must be selected by explicit discovery, not guessed after a request error.
func (a *Authorization) ReadRoomDelta(ctx context.Context, req RoomSyncRequest) (RoomDelta, error) {
	return a.readRoomDelta(ctx, req, nil)
}

// ReadRoomDeltaIfCurrent binds the request to a still-owned room generation
// immediately before the authenticated request is dispatched.
func (a *Authorization) ReadRoomDeltaIfCurrent(ctx context.Context, req RoomSyncRequest, current func() bool) (RoomDelta, error) {
	if current == nil || !current() {
		return RoomDelta{}, ErrRoomSync
	}
	return a.readRoomDelta(ctx, req, current)
}

func (a *Authorization) readRoomDelta(ctx context.Context, req RoomSyncRequest, current func() bool) (RoomDelta, error) {

	if a == nil || a.homeserver == nil || !validRoom(req.Room) || !validSegment(req.Connection) || len(req.Connection) > 16 ||
		len(req.Position) > 4096 || req.Position != "" && !validSecret(req.Position) ||
		req.Timeout < 0 || req.Timeout > 8*time.Second {
		return RoomDelta{}, ErrRoomSync
	}
	path := []string{"_matrix", "client", "unstable", "org.matrix.simplified_msc3575", "sync"}
	if req.StableSync {
		path = []string{"_matrix", "client", "v4", "sync"}
	}
	u, err := url.Parse(a.endpoint(path...))
	if err != nil {
		return RoomDelta{}, ErrRoomSync
	}
	q := u.Query()
	q.Set("timeout", strconv.FormatInt(req.Timeout.Milliseconds(), 10))
	if req.Position != "" {
		q.Set("pos", req.Position)
	}
	u.RawQuery = q.Encode()
	users, err := CanonicalRoomMembers(req.MemberUsers)
	if err != nil {
		return RoomDelta{}, err
	}
	state := [][2]string{
		{"m.room.encryption", ""}, {"m.room.member", "$ME"}, {"m.rtc.slot", "*"},
		{"org.matrix.msc4143.rtc.slot", "*"}, {"org.matrix.msc3401.call.member", "*"}, {"m.call.member", "*"},
	}
	for _, u := range users {
		state = append(state, [2]string{"m.room.member", u})
	}
	body := map[string]any{"conn_id": req.Connection,
		"room_subscriptions": map[string]any{req.Room: map[string]any{
			"timeline_limit": 20,
			"required_state": state,
		}},
		"extensions": map[string]any{stickyExtension: map[string]any{"enabled": true}},
	}
	raw, err := a.requestIfCurrent(ctx, http.MethodPost, u.String(), body, true, roomSyncMax, "MatrixRTC room sync", current)
	if err != nil {
		return RoomDelta{}, errors.Join(ErrRoomSync, err)
	}
	var response struct {
		Position   string                     `json:"pos"`
		Rooms      map[string]json.RawMessage `json:"rooms"`
		Extensions map[string]json.RawMessage `json:"extensions"`
	}
	if strictjson.Decode(raw, &response, false) != nil || response.Position == "" || len(response.Position) > 4096 || !validSecret(response.Position) {
		return RoomDelta{}, ErrRoomSync
	}
	out := RoomDelta{Position: response.Position}
	for name := range response.Rooms {
		if name != req.Room {
			return RoomDelta{}, ErrRoomSync
		}
	}
	if room, ok := response.Rooms[req.Room]; ok {
		var value *struct {
			Initial  bool              `json:"initial"`
			Limited  bool              `json:"limited"`
			Required []json.RawMessage `json:"required_state"`
			Timeline []json.RawMessage `json:"timeline"`
		}
		if strictjson.Decode(room, &value, false) != nil || value == nil {
			return RoomDelta{}, ErrRoomSync
		}
		out.RoomPresent, out.Initial, out.Limited = true, value.Initial, value.Limited
		out.State, out.Timeline = value.Required, value.Timeline
	}
	if ext, ok := response.Extensions[stickyExtension]; ok {
		var value *struct {
			Rooms map[string]struct {
				Events []json.RawMessage `json:"events"`
			} `json:"rooms"`
		}
		if strictjson.Decode(ext, &value, false) != nil || value == nil || value.Rooms == nil {
			return RoomDelta{}, ErrRoomSync
		}
		for name := range value.Rooms {
			if name != req.Room {
				return RoomDelta{}, ErrRoomSync
			}
		}
		if item, ok := value.Rooms[req.Room]; ok {
			if item.Events == nil {
				return RoomDelta{}, ErrRoomSync
			}
			out.StickySectionPresent = true
			out.Sticky = item.Events
		}
	}
	if len(out.State)+len(out.Timeline)+len(out.Sticky) > 256 {
		return RoomDelta{}, ErrRoomSync
	}
	return out, nil
}
