package focus

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

var ErrDedicatedAppserviceLoginUnsupported = errors.New("this homeserver does not allow dedicated application-service device login; no shared access token was substituted")

var ErrFreshAppserviceDevice = errors.New("pinned homeserver could not issue a fresh scoped application-service device")

type FreshAppserviceDevice struct {
	User, Device string
	token        string
}

func (d FreshAppserviceDevice) Token() string { return d.token }
func (d FreshAppserviceDevice) String() string {
	return "fresh application-service device (token redacted)"
}
func (d FreshAppserviceDevice) GoString() string { return d.String() }

// IssueFreshAppserviceDevice makes a single scoped Matrix login request.
// It intentionally omits device_id: asking for a known device ID can
// replace its token. The caller must have reserved a durable issuance
// intent and independently authorized this exact application-service user.
func (a *Authorization) IssueFreshAppserviceDevice(ctx context.Context, user, fallbackDevice string, current func() bool) (FreshAppserviceDevice, error) {
	if !validSegment(fallbackDevice) {
		return FreshAppserviceDevice{}, ErrFreshAppserviceDevice
	}
	return a.issueAppserviceDevice(ctx, user, fallbackDevice, current)
}

// IssueFirstAppserviceDevice has no predecessor to compare. Its caller must
// validate an exclusive ghost namespace and persist a one-shot user intent.
// The login never supplies a device ID.
func (a *Authorization) IssueFirstAppserviceDevice(ctx context.Context, user string, current func() bool) (FreshAppserviceDevice, error) {
	return a.issueAppserviceDevice(ctx, user, "", current)
}

func (a *Authorization) issueAppserviceDevice(ctx context.Context, user, fallbackDevice string, current func() bool) (FreshAppserviceDevice, error) {
	if a == nil || ctx == nil || ctx.Err() != nil || !validUser(user) || current == nil || !current() {
		return FreshAppserviceDevice{}, ErrFreshAppserviceDevice
	}
	input := struct {
		Type       string            `json:"type"`
		Identifier map[string]string `json:"identifier"`
		Display    string            `json:"initial_device_display_name"`
	}{
		Type:       "m.login.application_service",
		Identifier: map[string]string{"type": "m.id.user", "user": user},
		Display:    "WhatsApp MatrixRTC Go worker",
	}
	task, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	raw, e := a.requestIfCurrent(task, http.MethodPost, a.endpoint("_matrix", "client", "v3", "login"), input, true, 64<<10, "dedicated MatrixRTC application-service login", current)
	if e != nil || task.Err() != nil || !current() {
		var response *HTTPFailure
		if errors.As(e, &response) && response.MatrixCode == "M_APPSERVICE_LOGIN_UNSUPPORTED" {
			return FreshAppserviceDevice{}, ErrDedicatedAppserviceLoginUnsupported
		}
		return FreshAppserviceDevice{}, errors.Join(ErrFreshAppserviceDevice, e, task.Err())
	}
	defer clear(raw)
	var result struct {
		User   string `json:"user_id"`
		Device string `json:"device_id"`
		Token  string `json:"access_token"`
	}
	if strictjson.Decode(raw, &result, false) != nil || result.User != user || result.Device == fallbackDevice ||
		!validSegment(result.Device) || result.Device == "*" || len(result.Token) == 0 || len(result.Token) > 32<<10 ||
		strings.IndexFunc(result.Token, func(r rune) bool { return r <= ' ' || r >= 127 }) >= 0 {
		return FreshAppserviceDevice{}, ErrFreshAppserviceDevice
	}
	return FreshAppserviceDevice{User: result.User, Device: result.Device, token: result.Token}, nil
}
