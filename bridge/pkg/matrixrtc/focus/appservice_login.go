package focus

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

var ErrAppserviceLoginUnknown = errors.New("dedicated MatrixRTC device login is unconfirmed; do not repeat or replace it")

// LoginReceipt is a secrets-bearing result intended only for the private
// identity store. JSON and fmt output intentionally omit the token.
type LoginReceipt struct {
	User   string
	Device string
	token  string
}

func (LoginReceipt) String() string                 { return "Matrix RTC login receipt (redacted)" }
func (LoginReceipt) GoString() string               { return "Matrix RTC login receipt (redacted)" }
func (s LoginReceipt) TokenForPrivateStore() string { return s.token }

func ValidDedicatedDeviceID(value string) bool {
	// 160 random bits encoded as a fixed, printable base32 segment.
	if len(value) != len("RTC-GO-")+32 || !strings.HasPrefix(value, "RTC-GO-") {
		return false
	}
	for _, r := range value[len("RTC-GO-"):] {
		if !(r >= 'A' && r <= 'Z' || r >= '2' && r <= '7') {
			return false
		}
	}
	return true
}

// LoginReservedAppserviceDevice uses the appservice token for a single
// configured HTTPS request. The exclusive owner must have durably reserved a
// fresh random device ID before calling this. It cannot fetch or repeat a login
// or perform provisioning using the appservice token.
func LoginReservedAppserviceDevice(ctx context.Context, home, appToken, user, device string, policy LocalPolicy, transport http.RoundTripper, live func() bool) (LoginReceipt, error) {
	if ctx == nil || ctx.Err() != nil || live == nil || !live() || !validUser(user) || !ValidDedicatedDeviceID(device) {
		return LoginReceipt{}, ErrAppserviceLoginUnknown
	}
	// A Matrix user ID's first colon begins the possibly port-qualified
	// server name. Require the configured local application namespace.
	owner := strings.Index(user, ":")
	if owner <= 1 || user[owner+1:] != policy.serverName {
		return LoginReceipt{}, ErrAppserviceLoginUnknown
	}
	a, e := NewAuthorization(home, appToken, policy, transport)
	if e != nil {
		return LoginReceipt{}, ErrAppserviceLoginUnknown
	}
	body := map[string]any{"type": "m.login.application_service", "identifier": map[string]string{"type": "m.id.user", "user": user},
		"device_id": device, "initial_device_display_name": "WhatsApp MatrixRTC worker (Go)"}
	raw, e := a.requestIfCurrent(ctx, http.MethodPost, a.endpoint("_matrix", "client", "v3", "login"), body, true, 32<<10, "MatrixRTC dedicated device login", live)
	if e != nil {
		return LoginReceipt{}, errors.Join(ErrAppserviceLoginUnknown, e)
	}
	var s struct {
		User    string `json:"user_id"`
		Device  string `json:"device_id"`
		Token   string `json:"access_token"`
		Refresh string `json:"refresh_token"`
		Expires *int64 `json:"expires_in_ms"`
	}
	if strictjson.Decode(raw, &s, false) != nil || s.User != user || s.Device != device ||
		!validSecret(s.Token) || s.Token == appToken || s.Refresh != "" || s.Expires != nil || !live() {
		return LoginReceipt{}, ErrAppserviceLoginUnknown
	}
	return LoginReceipt{User: s.User, Device: s.Device, token: s.Token}, nil
}
