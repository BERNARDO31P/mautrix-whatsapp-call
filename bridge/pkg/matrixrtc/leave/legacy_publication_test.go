package leave

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

type legacyPublicationHTTP func(*http.Request) (*http.Response, error)

func (f legacyPublicationHTTP) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestLegacyMembershipArmsBeforePublishingAndProvesUnknownPublicationExactly(t *testing.T) {
	ctx := context.Background()
	own := Owner{Room: "!room:example.invalid", Slot: "m.call#room", User: "@owner:example.invalid", Device: "D", Member: "@owner:example.invalid:D"}
	root := t.TempDir()
	_ = os.Chmod(root, 0700)
	j, err := Open(root, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	policy, err := focus.NewLocalPolicy("matrix.example.invalid")
	if err != nil {
		t.Fatal(err)
	}
	var armed, cancelled, published, visible bool
	var stored json.RawMessage
	api, err := focus.NewAuthorization("https://matrix.example.invalid", "synthetic-token", policy, legacyPublicationHTTP(func(req *http.Request) (*http.Response, error) {
		reply := func(raw string) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(raw))}, nil
		}
		if req.Header.Get("Authorization") != "Bearer synthetic-token" {
			t.Fatal("used wrong Matrix bearer")
		}
		switch {
		case req.Method == "GET" && strings.HasSuffix(req.URL.Path, "/state"):
			if !visible {
				return reply("[]")
			}
			return reply(fmt.Sprintf(`[{"type":"org.matrix.msc3401.call.member","sender":%q,"state_key":%q,"event_id":"$state","content":%s}]`, own.User, own.StateKey(), stored))
		case req.Method == "PUT" && req.URL.Query().Has("org.matrix.msc4140.delay"):
			if armed || published {
				t.Fatal("late or repeated legacy leave arm")
			}
			armed = true
			return reply(`{"delay_id":"delay-fixture"}`)
		case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/delay-fixture"):
			var body map[string]string
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body["action"] != "cancel" {
				t.Fatal("unexpected delayed action")
			}
			cancelled = true
			return reply("{}")
		case req.Method == "PUT" && strings.HasSuffix(req.URL.Path, own.StateKey()):
			body, err := io.ReadAll(req.Body)
			if err != nil {
				t.Fatal(err)
			}
			if string(body) == "{}" {
				stored = body
				return reply(`{"event_id":"$left"}`)
			}
			if !armed || published {
				t.Fatal("unarmed or repeated legacy membership")
			}
			var marker map[string]json.RawMessage
			if json.Unmarshal(body, &marker) != nil || string(marker["membershipID"]) != fmt.Sprintf("%q", own.Member) ||
				string(marker["m.call.intent"]) != "\"video\"" || !strings.Contains(string(marker["foci_preferred"]), own.Room) {
				t.Fatal("wrong legacy state shape")
			}
			stored = body
			published = true
			return nil, errors.New("unconfirmed legacy publication")
		default:
			t.Fatalf("unexpected path %s %s", req.Method, req.URL)
		}
		return nil, errors.New("unreachable")
	}))
	if err != nil {
		t.Fatal(err)
	}
	member := &LegacyMembership{Journal: j, Backend: MatrixBackend{api}, Owner: own, Target: focus.Target{Flow: focus.LegacyOpenID, URL: "https://matrix.example.invalid/livekit/jwt"},
		Video: true, DelayedTimeout: 8 * time.Second, Current: func() bool { return true }}
	if _, err = member.Join(ctx); !errors.Is(err, ErrUnsettled) || !armed || !published {
		t.Fatal("unconfirmed publication was counted as established")
	}
	if err = member.Leave(ctx); !errors.Is(err, ErrUnsettled) || cancelled {
		t.Fatal("unknown publication lost the delayed safety net")
	}
	visible = true
	if err = member.Leave(ctx); err != nil || !cancelled || string(stored) != "{}" {
		t.Fatalf("exact legacy state did not settle: %v", err)
	}
}
