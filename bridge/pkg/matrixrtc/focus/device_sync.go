package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

const MaxDevicePage = 32
const MaxDeviceBody = 2 * 1024 * 1024

var ErrDeviceSync = errors.New("invalid or incomplete MatrixRTC to-device sync")

type DeviceSyncRequest struct {
	Connection, Position, Since string
	StableSync                  bool
	Timeout                     time.Duration
}

type DeviceDelta struct {
	Position, Next string
	Events         []json.RawMessage
}

func deviceCursor(value string) (uint64, bool) {
	u, err := strconv.ParseUint(value, 10, 63)
	return u, err == nil && strconv.FormatUint(u, 10) == value
}

// ReadDeviceDelta performs only the scoped to-device extension. Since is an
// acknowledgement on Synapse, not just a filter. The caller must supply the
// last durably committed device cursor, never the last downloaded response.
func (a *Authorization) readDeviceDelta(ctx context.Context, req DeviceSyncRequest, live func() bool) (DeviceDelta, error) {
	if a == nil || !validSegment(req.Connection) || len(req.Connection) > 16 || len(req.Position) > 4096 ||
		req.Position != "" && !validSecret(req.Position) || req.Timeout < 0 || req.Timeout > 8*time.Second {
		return DeviceDelta{}, ErrDeviceSync
	}
	since := uint64(0)
	if req.Since != "" {
		var ok bool
		since, ok = deviceCursor(req.Since)
		if !ok {
			return DeviceDelta{}, ErrDeviceSync
		}
	}
	path := []string{"_matrix", "client", "unstable", "org.matrix.simplified_msc3575", "sync"}
	if req.StableSync {
		path = []string{"_matrix", "client", "v4", "sync"}
	}
	endpoint, err := url.Parse(a.endpoint(path...))
	if err != nil {
		return DeviceDelta{}, ErrDeviceSync
	}
	q := endpoint.Query()
	q.Set("timeout", strconv.FormatInt(req.Timeout.Milliseconds(), 10))
	if req.Position != "" {
		q.Set("pos", req.Position)
	}
	endpoint.RawQuery = q.Encode()
	options := map[string]any{"enabled": true, "limit": MaxDevicePage}
	if req.Since != "" {
		options["since"] = req.Since
	}
	payload := map[string]any{"conn_id": req.Connection, "extensions": map[string]any{"to_device": options}}
	raw, err := a.requestIfCurrent(ctx, http.MethodPost, endpoint.String(), payload, true, MaxDeviceBody, "MatrixRTC to-device sync", live)
	if err != nil {
		return DeviceDelta{}, errors.Join(ErrDeviceSync, err)
	}
	var v struct {
		Position   string `json:"pos"`
		Extensions struct {
			ToDevice *struct {
				Next   string            `json:"next_batch"`
				Events []json.RawMessage `json:"events"`
			} `json:"to_device"`
		} `json:"extensions"`
	}
	if strictjson.Decode(raw, &v, false) != nil || !validSecret(v.Position) || len(v.Position) > 4096 ||
		v.Extensions.ToDevice == nil || v.Extensions.ToDevice.Events == nil || len(v.Extensions.ToDevice.Events) > MaxDevicePage {
		return DeviceDelta{}, ErrDeviceSync
	}
	next, valid := deviceCursor(v.Extensions.ToDevice.Next)
	if !valid || next < since || next == since && len(v.Extensions.ToDevice.Events) > 0 {
		return DeviceDelta{}, ErrDeviceSync
	}
	return DeviceDelta{v.Position, v.Extensions.ToDevice.Next, v.Extensions.ToDevice.Events}, nil
}

type DeviceInboxIdentity struct{ Homeserver, User, Device string }
type VerifiedDeviceInbox struct {
	authorization *Authorization
	identity      DeviceInboxIdentity
	live          func() bool
}

// OpenVerifiedDeviceInbox first confirms which Matrix device this token
// represents. A cursor must never acknowledge another device's inbox.
func (a *Authorization) OpenVerifiedDeviceInbox(ctx context.Context, user, device string, live func() bool) (*VerifiedDeviceInbox, error) {
	if a == nil || live == nil || !live() {
		return nil, ErrDeviceSync
	}
	url := a.homeserver.base.String()
	if err := a.VerifySession(ctx, url, a.homeserver.token, user, device); err != nil {
		return nil, err
	}
	if !live() {
		return nil, ErrDeviceSync
	}
	return &VerifiedDeviceInbox{a, DeviceInboxIdentity{strings.TrimRight(url, "/"), user, device}, live}, nil
}
func (d *VerifiedDeviceInbox) DeviceIdentity() DeviceInboxIdentity {
	if d == nil {
		return DeviceInboxIdentity{}
	}
	return d.identity
}
func (d *VerifiedDeviceInbox) ReadDeviceDelta(ctx context.Context, req DeviceSyncRequest) (DeviceDelta, error) {
	if d == nil || !d.live() {
		return DeviceDelta{}, ErrDeviceSync
	}
	return d.authorization.readDeviceDelta(ctx, req, d.live)
}
