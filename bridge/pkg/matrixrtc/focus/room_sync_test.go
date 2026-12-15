package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"
)

func TestRoomSyncScopedRequestPreservesTimelineAndStickyDeltas(t *testing.T) {
	const room = "!call:matrix.example.invalid"
	auth := authForTest(t, func(req *http.Request) (*http.Response, error) {
		if req.Method != "POST" || req.URL.Path != "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync" ||
			req.URL.Query().Get("pos") != "a+=z" || req.URL.Query().Get("timeout") != "250" ||
			req.Header.Get("Authorization") != "Bearer "+clientBearer {
			t.Fatalf("incorrect room request: %s %v", req.Method, req.URL)
		}
		var payload struct {
			Connection string                     `json:"conn_id"`
			Rooms      map[string]json.RawMessage `json:"room_subscriptions"`
			Extensions map[string]json.RawMessage `json:"extensions"`
		}
		if err := json.NewDecoder(req.Body).Decode(&payload); err != nil || payload.Connection != "rtc-c" ||
			len(payload.Rooms) != 1 || payload.Rooms[room] == nil || len(payload.Extensions) != 1 || payload.Extensions[stickyExtension] == nil {
			t.Fatalf("extra room or unsafe sync extensions: %+v %v", payload, err)
		}
		return mockReply(200, `{"pos":"b","rooms":{"!call:matrix.example.invalid":{"limited":true,"initial":true,"required_state":[{"type":"m.room.encryption"}],"timeline":[{"event_id":"$timeline","msc4354_sticky":{"duration_ms":1000}}]}},"extensions":{"org.matrix.msc4354.sticky_events":{"rooms":{"!call:matrix.example.invalid":{"events":[{"event_id":"$extension"}]}}}}}`), nil
	})
	out, err := auth.ReadRoomDelta(context.Background(), RoomSyncRequest{Connection: "rtc-c", Room: room, Position: "a+=z", Timeout: 250 * time.Millisecond})
	if err != nil || out.Position != "b" || !out.Limited || !out.Initial || !out.RoomPresent || !out.StickySectionPresent ||
		len(out.Timeline) != 1 || len(out.Sticky) != 1 || len(out.State) != 1 {
		t.Fatalf("unexpected room response: %+v %v", out, err)
	}
}

func TestRoomSyncAbsenceAndMalformedExtensionsNeverSuggestCompleteness(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		fail        bool
	}{
		{"healthy quiet delta", `{"pos":"new","extensions":{}}`, false},
		{"another room", `{"pos":"new","rooms":{"!other:matrix.example.invalid":{}}}`, true},
		{"null sticky events", `{"pos":"new","extensions":{"org.matrix.msc4354.sticky_events":{"rooms":{"!call:matrix.example.invalid":{"events":null}}}}}`, true},
		{"invalid extension", `{"pos":"new","extensions":{"org.matrix.msc4354.sticky_events":null}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auth := authForTest(t, func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != "/_matrix/client/v4/sync" {
					t.Fatal("wrong selected sync endpoint")
				}
				return mockReply(200, tc.reply), nil
			})
			out, err := auth.ReadRoomDelta(context.Background(), RoomSyncRequest{Connection: "rtc-c", Room: "!call:matrix.example.invalid", StableSync: true})
			if errors.Is(err, ErrRoomSync) != tc.fail || out.RoomPresent || out.StickySectionPresent {
				t.Fatalf("unknown response emitted current view: %+v %v", out, err)
			}
		})
	}
}

func TestRoomSyncUsesOnlyTheIndependentlySelectedRoomMembers(t *testing.T) {
	const room = "!call:matrix.example.invalid"
	var invocations int
	auth := authForTest(t, func(req *http.Request) (*http.Response, error) {
		invocations++
		var body struct {
			Rooms map[string]struct {
				State [][2]string `json:"required_state"`
			} `json:"room_subscriptions"`
		}
		if json.NewDecoder(req.Body).Decode(&body) != nil || len(body.Rooms) != 1 {
			t.Fatal("added an unrelated room")
		}
		var selected []string
		for _, s := range body.Rooms[room].State {
			if s[0] == "m.room.member" {
				selected = append(selected, s[1])
			}
		}
		want := []string{"$ME", "@ghost:matrix.example.invalid", "@human:matrix.example.invalid"}
		if !slices.Equal(selected, want) {
			t.Fatalf("incorrect join selectors: %v", selected)
		}
		return mockReply(200, `{"pos":"a"}`), nil
	})
	req := RoomSyncRequest{Room: room, Connection: "group-proof", MemberUsers: []string{"@human:matrix.example.invalid", "@ghost:matrix.example.invalid"}}
	if _, err := auth.ReadRoomDelta(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if req.MemberUsers[0] != "@human:matrix.example.invalid" {
		t.Fatal("caller selectors were mutated")
	}
	for _, bad := range [][]string{{"*"}, {"$ME"}, {"@ghost:matrix.example.invalid", "@ghost:matrix.example.invalid"}, make([]string, 35)} {
		req.MemberUsers = bad
		if _, err := auth.ReadRoomDelta(context.Background(), req); !errors.Is(err, ErrRoomSync) || invocations != 1 {
			t.Fatal("unscoped member request used auth")
		}
	}
}
