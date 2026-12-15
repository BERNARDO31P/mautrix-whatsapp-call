//go:build linux

package identity

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

type sessionRT func(*http.Request) (*http.Response, error)

func (f sessionRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDedicatedGoSessionWritesOnlyOwnedFilesAndRechecksExactDeviceOnReopen(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	legacy := filepath.Join(root, "session.json")
	const notForGo = "legacy fallback fixture must not be read or rewritten"
	if e := os.WriteFile(legacy, []byte(notForGo), 0600); e != nil {
		t.Fatal(e)
	}
	l, e := Acquire(root)
	if e != nil {
		t.Fatal(e)
	}
	const home = "https://matrix.example.invalid"
	const user = "@whatsapp_15550000000:matrix.example.invalid"
	const fallback = "RUST-FALLBACK"
	const appToken = "synthetic-appservice-secret"
	const deviceToken = "synthetic-dedicated-device-secret"
	var requested string
	logins, whoamis := 0, 0
	wrongWhoami := false
	policy, e := focus.NewLocalPolicy("matrix.example.invalid")
	if e != nil {
		t.Fatal(e)
	}
	rt := sessionRT(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "matrix.example.invalid" || r.URL.Scheme != "https" || r.GetBody != nil {
			t.Fatal("credentials or automatic retry were not pinned to the request")
		}
		var body any
		switch r.Method + " " + r.URL.Path {
		case "POST /_matrix/client/v3/login":
			logins++
			if r.Header.Get("Authorization") != "Bearer "+appToken {
				t.Fatal("wrong login authenticator")
			}
			var req struct {
				Type   string `json:"type"`
				Device string `json:"device_id"`
				User   struct {
					User string `json:"user"`
				} `json:"identifier"`
			}
			if json.NewDecoder(r.Body).Decode(&req) != nil || req.Type != "m.login.application_service" ||
				req.User.User != user || !focus.ValidDedicatedDeviceID(req.Device) || req.Device == fallback {
				t.Fatal("login request could reuse or escape the reserved local device")
			}
			requested = req.Device
			var intent loginIntent
			if e = l.readPrivate(goLoginIntent, &intent); e != nil || intent.Device != requested || intent.Fallback != fallback {
				t.Fatal("network login sent before exact local device reservation was durable")
			}
			body = map[string]any{"user_id": user, "device_id": requested, "access_token": deviceToken,
				"well_known": map[string]any{"m.homeserver": map[string]string{"base_url": "https://ignore.example.invalid"}}}
		case "GET /_matrix/client/v3/account/whoami":
			whoamis++
			if r.Header.Get("Authorization") != "Bearer "+deviceToken {
				t.Fatal("appservice token reused as a device credential")
			}
			var s goSession
			if e = l.readPrivate(goSessionFile, &s); e != nil || s.Token != deviceToken || s.Scope.Device != requested {
				t.Fatal("token not stored privately before fresh verification")
			}
			device := requested
			if wrongWhoami {
				device = fallback
			}
			body = map[string]string{"user_id": user, "device_id": device}
		default:
			t.Fatalf("unexpected endpoint %s %s", r.Method, r.URL.Path)
		}
		b, e := json.Marshal(body)
		if e != nil {
			t.Fatal(e)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(b)))}, nil
	})
	client, first, e := DedicatedGoSession(ctx, l, home, user, fallback, appToken, policy, rt)
	if e != nil || client == nil || first.Device != requested || logins != 1 || whoamis != 1 {
		t.Fatalf("dedicated session invalid: %v", e)
	}
	raw, e := os.ReadFile(legacy)
	if e != nil || string(raw) != notForGo {
		t.Fatal("fallback session was changed")
	}
	for _, name := range []string{goLoginIntent, goSessionFile} {
		s, e := os.Stat(filepath.Join(root, name))
		if e != nil || s.Mode().Perm() != 0600 {
			t.Fatal("session metadata or token is not private")
		}
	}
	if e = l.Close(); e != nil {
		t.Fatal(e)
	}
	l, e = Acquire(root)
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	client, again, e := DedicatedGoSession(ctx, l, home, user, fallback, "", policy, rt)
	if e != nil || client == nil || again != first || logins != 1 || whoamis != 2 {
		t.Fatalf("open reused credentials without verification or minted new login: %v", e)
	}
	wrongWhoami = true
	if client, _, e = DedicatedGoSession(ctx, l, home, user, fallback, "", policy, rt); e == nil || client != nil {
		t.Fatal("changed device authority reused a persisted session")
	}
	if client, _, e = DedicatedGoSession(ctx, l, home, user, "different-fallback", "", policy, rt); !errors.Is(e, ErrInvalidIdentity) || client != nil || whoamis != 3 {
		t.Fatal("wrong reservation binding performed network verification")
	}
}

func TestReservedGoLoginAfterRedirectCannotBeReplayedAndDoesNotLeakToken(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	l, e := Acquire(root)
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	p, e := focus.NewLocalPolicy("matrix.example.invalid")
	if e != nil {
		t.Fatal(e)
	}
	logins := 0
	rt := sessionRT(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "matrix.example.invalid" || r.URL.Path != "/_matrix/client/v3/login" {
			t.Fatal("authorization escaped to a redirected endpoint")
		}
		logins++
		h := http.Header{"Location": {"https://untrusted.example.invalid/capture"}}
		return &http.Response{StatusCode: 307, Header: h, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	for i := 0; i < 2; i++ {
		client, _, e := DedicatedGoSession(ctx, l, "https://matrix.example.invalid", "@whatsapp_15550000000:matrix.example.invalid", "FALLBACK", "as-test-secret", p, rt)
		if client != nil || !errors.Is(e, ErrGoSessionUnconfirmed) || strings.Contains(e.Error(), "as-test-secret") {
			t.Fatal("ambiguous login was reported ready or leaked credentials")
		}
	}
	if logins != 1 {
		t.Fatal("a failed session reservation retried the login automatically")
	}
	if _, e = os.Stat(filepath.Join(root, goSessionFile)); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("unexpected token bound to unconfirmed redirect")
	}
}
