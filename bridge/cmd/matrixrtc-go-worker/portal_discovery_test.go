//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type portalDiscoveryTransport func(*http.Request) (*http.Response, error)

func (f portalDiscoveryTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

const (
	inventoryBot   = "@whatsappbot:example.invalid"
	inventoryGhost = "@whatsapp_123:example.invalid"
	inventoryHuman = "@person:example.invalid"
)

func portalStateFixture(t *testing.T, group bool, edit func([]map[string]any) []map[string]any) string {
	t.Helper()
	event := func(typ, key, sender string, content any) map[string]any {
		return map[string]any{"type": typ, "state_key": key, "sender": sender, "content": content}
	}
	jid := "123@s.whatsapp.net"
	if group {
		jid = "456@g.us"
	}
	state := []map[string]any{
		event("m.bridge", "whatsapp", inventoryBot, map[string]any{"bridgebot": inventoryBot, "protocol": map[string]string{"id": "whatsapp"}, "channel": map[string]string{"id": jid}, "com.beeper.room_type.v2": "dm"}),
		event("m.room.encryption", "", inventoryBot, map[string]string{"algorithm": "m.megolm.v1.aes-sha2"}),
		event("io.element.functional_members", "", inventoryBot, map[string]any{"service_members": []string{inventoryBot}}),
	}
	for _, user := range []string{inventoryBot, inventoryHuman, inventoryGhost} {
		state = append(state, event("m.room.member", user, user, map[string]string{"membership": "join"}))
	}
	if edit != nil {
		state = edit(state)
	}
	body, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func discoveryPlanFixture(t *testing.T) portalDiscoveryPlan {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	p := portalDiscoveryPlan{Homeserver: "https://example.invalid", MatrixServer: "example.invalid", FocusServer: "focus.example.invalid",
		Registration: filepath.Join(dir, "registration.yaml"), Report: filepath.Join(dir, "report.json"), GroupMedia: true}
	reg := `as_token: fixture-as-token
sender_localpart: whatsappbot
namespaces:
  users:
    - exclusive: true
      regex: '@whatsapp_[0-9]+:example\.invalid'
    - exclusive: false
      regex: '@person:example\.invalid'
`
	if err := os.WriteFile(p.Registration, []byte(reg), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReadOnlyDiscoveryUsesExactLocalBotAndInventoriesCurrentPortals(t *testing.T) {
	p := discoveryPlanFixture(t)
	dm := portalStateFixture(t, false, nil)
	group := portalStateFixture(t, true, nil)
	bad := portalStateFixture(t, false, func(state []map[string]any) []map[string]any {
		// A human cannot make a room eligible by claiming to be the bot.
		state[0]["sender"] = inventoryHuman
		return state
	})
	extraPerson := portalStateFixture(t, false, func(state []map[string]any) []map[string]any {
		state[2]["content"] = map[string]any{"service_members": []string{inventoryBot, "@another:example.invalid"}}
		return append(state, map[string]any{"type": "m.room.member", "state_key": "@another:example.invalid", "sender": inventoryBot, "content": map[string]string{"membership": "join"}})
	})
	calls := 0
	transport := portalDiscoveryTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Method != "GET" || r.URL.Host != "example.invalid" || r.URL.Query().Get("user_id") != inventoryBot || len(r.URL.Query()) != 1 || r.Header.Get("Authorization") != "Bearer fixture-as-token" {
			t.Fatalf("escaped the read-only bot scope: %s %s", r.Method, r.URL)
		}
		code, body := 200, ""
		switch r.URL.Path {
		case "/_matrix/client/v3/account/whoami":
			body = `{"user_id":"@whatsappbot:example.invalid","is_guest":false}`
		case "/_matrix/client/v3/joined_rooms":
			body = `{"joined_rooms":["!group:example.invalid","!spoof:example.invalid","!dm:example.invalid","!extra:example.invalid","!unreadable:example.invalid"]}`
		case "/_matrix/client/v3/rooms/!dm:example.invalid/state":
			body = dm
		case "/_matrix/client/v3/rooms/!group:example.invalid/state":
			body = group
		case "/_matrix/client/v3/rooms/!spoof:example.invalid/state":
			body = bad
		case "/_matrix/client/v3/rooms/!extra:example.invalid/state":
			body = extraPerson
		case "/_matrix/client/v3/rooms/!unreadable:example.invalid/state":
			code, body = 503, `{}`
		default:
			t.Fatalf("unexpected discovery request %s", r.URL.Path)
		}
		return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	report, err := discoverPortals(context.Background(), p, transport)
	if err != nil || calls != 7 || report.Complete || report.Unreadable != 1 || len(report.Portals) != 2 {
		t.Fatalf("unexpected inventory or completeness: %+v %v (%d reads)", report, err, calls)
	}
	if report.Portals[0].Kind != "dm" || report.Portals[1].Kind != "group" ||
		len(report.Portals[0].Ghosts) != 1 || report.Portals[0].Ghosts[0] != inventoryGhost ||
		len(report.Portals[1].Ghosts) != 1 || report.Portals[1].Ghosts[0] != inventoryGhost {
		t.Fatalf("did not discover exact DM and group ghost: %+v", report)
	}
	fi, err := os.Stat(p.Report)
	if err != nil || fi.Mode().Perm() != 0600 {
		t.Fatalf("report was not created privately: %v", err)
	}
	if data, err := os.ReadFile(p.Report); err != nil || strings.Contains(string(data), "fixture-as-token") || strings.Contains(string(data), inventoryHuman) {
		t.Fatalf("report contains unnecessary personal data or credentials: %v", err)
	}
	if _, err = discoverPortals(context.Background(), p, transport); err == nil || calls != 7 {
		t.Fatal("discovery overwrote an existing report")
	}
}

func TestPortalDiscoveryRejectsWrongBotBeforeReadingRooms(t *testing.T) {
	p := discoveryPlanFixture(t)
	calls := 0
	f := portalDiscoveryTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"user_id":"@wrong:example.invalid"}`))}, nil
	})
	if _, err := discoverPortals(context.Background(), p, f); err == nil || calls != 1 || !absentFile(p.Report) {
		t.Fatal("unexpected identity could list rooms or publish discovery results")
	}
}

func TestPortalDiscoveryDoesNotInferLegacyDMWhenV2IsExplicitlyNull(t *testing.T) {
	var marker discoveryBridgeEvent
	if err := json.Unmarshal([]byte(`{"channel":{"id":"999@s.whatsapp.net"},"com.beeper.room_type":"dm","com.beeper.room_type.v2":null}`), &marker); err != nil {
		t.Fatal(err)
	}
	if marker.kind() != "" {
		t.Fatal("explicit null v2 type must not fall back to legacy dm")
	}
}

func TestPortalDiscoveryRequiresUnambiguousPortalAndExplicitGroupGhostDiscovery(t *testing.T) {
	bot := inventoryBot
	ns := func(user string) bool { return user == inventoryGhost }
	for _, test := range []struct {
		name           string
		group, enabled bool
		edit           func([]map[string]any) []map[string]any
		wantErr        bool
		wantKind       string
	}{
		{name: "aggregate group still discovered", group: true, wantKind: "group"},
		{name: "conflicting bridge", edit: func(state []map[string]any) []map[string]any {
			return append(state, map[string]any{"type": "uk.half-shot.bridge", "state_key": "whatsapp", "sender": bot, "content": map[string]any{
				"bridgebot": bot, "protocol": map[string]string{"id": "whatsapp"}, "channel": map[string]string{"id": "different@s.whatsapp.net"}, "com.beeper.room_type": "dm"}})
		}},
		{name: "duplicate member", wantErr: true, edit: func(state []map[string]any) []map[string]any { return append(state, state[len(state)-1]) }},
		{name: "ghost left", edit: func(state []map[string]any) []map[string]any {
			state[len(state)-1]["content"] = map[string]string{"membership": "leave"}
			return state
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := classifyPortal([]byte(portalStateFixture(t, test.group, test.edit)), "!room:example.invalid", bot, "example.invalid", ns, test.enabled)
			if got.Kind != test.wantKind || len(got.Ghosts) > 0 || (err != nil) != test.wantErr {
				t.Fatalf("unexpected room result: %+v %v", got, err)
			}
		})
	}
}
