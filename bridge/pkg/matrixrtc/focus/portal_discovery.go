package focus

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

// AppservicePortalReader is used by offline provisioning preparation only.
// It fixes impersonation to the registered bot and exposes no write methods.
type AppservicePortalReader struct {
	auth *Authorization
	bot  string
}

var ErrPortalDiscovery = errors.New("could not authenticate or read the MatrixRTC portal inventory")

const MaxDiscoveryRooms = 4096

func (a *Authorization) OpenAppservicePortalReader(ctx context.Context, bot string) (*AppservicePortalReader, error) {
	if a == nil || !validUser(bot) || ctx == nil || ctx.Err() != nil {
		return nil, ErrPortalDiscovery
	}
	r := &AppservicePortalReader{auth: a, bot: bot}
	if err := r.verify(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *AppservicePortalReader) get(ctx context.Context, limit int, tail ...string) ([]byte, error) {
	if r == nil || r.auth == nil || ctx == nil || ctx.Err() != nil {
		return nil, ErrPortalDiscovery
	}
	u, err := url.Parse(r.auth.endpoint(append([]string{"_matrix", "client", "v3"}, tail...)...))
	if err != nil {
		return nil, ErrPortalDiscovery
	}
	u.RawQuery = url.Values{"user_id": []string{r.bot}}.Encode()
	task, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	value, err := r.auth.request(task, http.MethodGet, u.String(), nil, true, limit, "MatrixRTC portal inventory")
	if err != nil || task.Err() != nil {
		return nil, ErrPortalDiscovery
	}
	return value, nil
}

func (r *AppservicePortalReader) verify(ctx context.Context) error {
	var got struct {
		User  string `json:"user_id"`
		Guest bool   `json:"is_guest"`
	}
	b, err := r.get(ctx, limitTokenBytes, "account", "whoami")
	if err != nil || strictjson.Decode(b, &got, false) != nil || got.User != r.bot || got.Guest {
		return ErrPortalDiscovery
	}
	return nil
}

func (r *AppservicePortalReader) JoinedRooms(ctx context.Context) ([]string, error) {
	var got struct {
		Rooms []string `json:"joined_rooms"`
	}
	b, err := r.get(ctx, 1<<20, "joined_rooms")
	if err != nil || strictjson.Decode(b, &got, false) != nil || got.Rooms == nil || len(got.Rooms) > MaxDiscoveryRooms {
		return nil, ErrPortalDiscovery
	}
	seen := make(map[string]bool, len(got.Rooms))
	for _, room := range got.Rooms {
		// Reject path separators even when percent-encoding would preserve
		// them. The room list must not select another Matrix endpoint.
		if !validRoom(room) || strings.ContainsAny(room, "/\\%?#") || seen[room] {
			return nil, ErrPortalDiscovery
		}
		seen[room] = true
	}
	return got.Rooms, nil
}

func (r *AppservicePortalReader) RoomState(ctx context.Context, room string) ([]byte, error) {
	if !validRoom(room) || strings.ContainsAny(room, "/\\%?#") {
		return nil, ErrPortalDiscovery
	}
	return r.get(ctx, 8<<20, "rooms", room, "state")
}
