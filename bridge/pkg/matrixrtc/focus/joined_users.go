package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

var ErrJoinedUsers = errors.New("MatrixRTC current joined room audience is unavailable")

// ReadJoinedUsers obtains the exact joined_members response for this room.
// It returns only user IDs, never display names. A missing or oversized
// result is not treated as an exclusive direct room.
func (a *Authorization) ReadJoinedUsers(ctx context.Context, room string, current func() bool) ([]string, error) {
	if a == nil || ctx == nil || ctx.Err() != nil || !validRoom(room) || current == nil || !current() {
		return nil, ErrJoinedUsers
	}
	raw, e := a.requestIfCurrent(ctx, http.MethodGet, a.endpoint("_matrix", "client", "v3", "rooms", room, "joined_members"), nil, true, 128<<10, "MatrixRTC current joined room audience", current)
	if e != nil {
		return nil, errors.Join(ErrJoinedUsers, e)
	}
	var response struct {
		Joined map[string]json.RawMessage `json:"joined"`
	}
	if strictjson.Decode(raw, &response, false) != nil || response.Joined == nil || len(response.Joined) == 0 ||
		len(response.Joined) > 128 || !current() {
		return nil, ErrJoinedUsers
	}
	out := make([]string, 0, len(response.Joined))
	for u, v := range response.Joined {
		var marker map[string]json.RawMessage
		if !validUser(u) || len(u) > 512 || strictjson.Decode(v, &marker, false) != nil || marker == nil {
			return nil, ErrJoinedUsers
		}
		out = append(out, u)
	}
	slices.Sort(out)
	return out, nil
}
