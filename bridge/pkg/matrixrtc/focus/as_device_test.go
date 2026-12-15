package focus

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestFreshAppserviceDeviceDoesNotRequestOrAcceptTheFallbackDevice(t *testing.T) {
	for _, dev := range []string{"GO1", "RUST1"} {
		t.Run(dev, func(t *testing.T) {
			calls := 0
			a := authForTest(t, func(req *http.Request) (*http.Response, error) {
				calls++
				payload := requireRequest(t, req, "POST", hsHost, "/_matrix/client/v3/login", "Bearer "+clientBearer)
				if len(payload) != 3 || string(payload["type"]) != `"m.login.application_service"` ||
					!strings.Contains(string(payload["identifier"]), "@approved:example.invalid") || payload["device_id"] != nil {
					t.Fatal("login tried to reuse a device or escaped the scoped user")
				}
				return mockReply(200, fmt.Sprintf(`{"user_id":"@approved:example.invalid","device_id":%q,"access_token":"synthetic-issued-token"}`, dev)), nil
			})
			d, e := a.IssueFreshAppserviceDevice(context.Background(), "@approved:example.invalid", "RUST1", func() bool { return true })
			if calls != 1 || (e == nil) != (dev == "GO1") {
				t.Fatalf("unexpected response handling after %d login requests: %v", calls, e)
			}
			if e == nil && (d.Device != dev || d.Token() == "" || strings.Contains(fmt.Sprintf("%#v", d), d.Token())) {
				t.Fatal("issued device was not preserved or the token was printable")
			}
		})
	}
}

func TestDedicatedAppserviceLoginUnsupportedDoesNotFallback(t *testing.T) {
	calls := 0
	a := authForTest(t, func(req *http.Request) (*http.Response, error) {
		calls++
		requireRequest(t, req, "POST", hsHost, "/_matrix/client/v3/login", "Bearer "+clientBearer)
		return mockReply(400, "{\"errcode\":\"M_APPSERVICE_LOGIN_UNSUPPORTED\"}"), nil
	})
	device, e := a.IssueFirstAppserviceDevice(context.Background(), "@approved:example.invalid", func() bool { return true })
	if !errors.Is(e, ErrDedicatedAppserviceLoginUnsupported) || device.Token() != "" || calls != 1 {
		t.Fatal("unsupported login silently escalated or retried")
	}
}
