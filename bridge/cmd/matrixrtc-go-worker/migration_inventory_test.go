//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

type fixtureNativeRoomSource struct{ raw []byte }

func (f fixtureNativeRoomSource) JoinedRooms(context.Context) ([]string, error) {
	return []string{"!dm:example.invalid"}, nil
}
func (f fixtureNativeRoomSource) RoomState(_ context.Context, room string) ([]byte, error) {
	if room != "!dm:example.invalid" {
		return nil, errConfig
	}
	return f.raw, nil
}

func TestNativeInventoryProposesOnlyExactKnownEligibleRoutes(t *testing.T) {
	db, e := sql.Open("sqlite3", filepath.Join(t.TempDir(), "bridge.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	_, e = db.Exec(`CREATE TABLE portal(bridge_id TEXT,id TEXT,receiver TEXT,mxid TEXT,room_type TEXT,other_user_id TEXT,user_blocked BOOLEAN);
		CREATE TABLE user_login(bridge_id TEXT,id TEXT,user_mxid TEXT);
		CREATE TABLE user_portal(bridge_id TEXT,user_mxid TEXT,login_id TEXT,portal_id TEXT,portal_receiver TEXT);
		INSERT INTO portal VALUES ('','123@s.whatsapp.net','login','!dm:example.invalid','dm','123',false);
		INSERT INTO user_login VALUES ('','login',?);`, inventoryHuman)
	if e != nil {
		t.Fatal(e)
	}
	room := func(block bool) fixtureNativeRoomSource {
		required := 0
		if block {
			required = 100
		}
		return fixtureNativeRoomSource{raw: []byte(portalStateFixture(t, false, func(state []map[string]any) []map[string]any {
			return append(state, map[string]any{"type": "m.room.power_levels", "state_key": "", "sender": inventoryBot,
				"content": map[string]any{"events_default": required, "state_default": required, "users_default": 0}})
		}))}
	}
	trusted := legacyReadyPair{User: inventoryGhost, Device: "NATIVE"}
	ops := legacyInventoryOps{db: db, matrix: room(false),
		ghostForID: func(v string) (string, bool) { return inventoryGhost, v == "123" },
		masters: func(_ context.Context, in legacyReadyPair) (string, error) {
			if in != trusted {
				return "", errConfig
			}
			return "synthetic-master", nil
		},
		deviceIDs: func(_ context.Context, in legacyReadyPair, u string) ([]string, error) {
			if in != trusted || u != inventoryHuman {
				return nil, errConfig
			}
			return []string{"OLD", "UNVERIFIED"}, nil
		},
		pins: func(_ context.Context, in legacyReadyPair, u, device string) (trust.LegacyPin, error) {
			if in != trusted || u != inventoryHuman {
				return trust.LegacyPin{}, errConfig
			}
			if device != "OLD" {
				return trust.LegacyPin{}, trust.ErrLegacyNotVerified
			}
			return trust.LegacyPin{User: u, Device: device, Master: "synthetic-peer-master"}, nil
		},
	}
	ctx := context.Background()
	ns := func(u string) bool { return u == inventoryGhost }
	base := issuePlan{MatrixServer: "example.invalid"}
	got, policy, e := discoverLegacyPlans(ctx, base, []legacyReadyPair{trusted}, inventoryBot, ns, ops)
	if e != nil || len(got.Profiles) != 1 || got.Profiles[0].Login != "login" || len(policy.Devices) != 1 ||
		policy.Devices[0].Device != "OLD" || len(policy.Routes) != 2 || len(policy.CallLinks) != 0 || len(policy.GroupPublishers) != 0 {
		t.Fatal("automatic plan proposed a nonexact legacy route or lost known eligible paths", e)
	}
	ops.matrix = room(true)
	got, policy, e = discoverLegacyPlans(ctx, base, []legacyReadyPair{trusted}, inventoryBot, ns, ops)
	if !errors.Is(e, errConfig) || len(got.Profiles) != 0 || len(policy.Routes) != 0 {
		t.Fatal("a room restricting call state authorized migration", e)
	}
	var report *legacyPreparationProblem
	expected := legacyDiscoveryCounts{rooms: 1, portals: 1, readyPortals: 1, portalOwners: 1,
		verifiedLogins: 1, storedDevices: 2, trustedDevices: 1}
	if !errors.As(e, &report) || report.evidence != expected {
		t.Fatal("aggregate diagnostic did not distinguish existing trust from call permissions", e)
	}
	ops.matrix = room(false)
	got, policy, e = discoverLegacyPlans(ctx, base, []legacyReadyPair{trusted, {User: inventoryBot, Device: "OTHER"}}, inventoryBot, ns, ops)
	if !errors.Is(e, errConfig) || len(got.Profiles) != 0 || len(policy.Routes) != 0 {
		t.Fatal("missing native identity silently produced a partial plan", e)
	}
	var review []legacyReviewRoute
	ops.review = &review
	ops.pins = func(context.Context, legacyReadyPair, string, string) (trust.LegacyPin, error) {
		return trust.LegacyPin{}, trust.ErrLegacyNotVerified
	}
	got, policy, e = discoverLegacyPlans(ctx, base, []legacyReadyPair{trusted}, inventoryBot, ns, ops)
	if !errors.Is(e, errConfig) || len(got.Profiles) != 0 || len(policy.Routes) != 0 || len(review) != 2 ||
		review[0].SavedTrust || review[1].SavedTrust || review[0].Caller != inventoryHuman || review[0].Ghost != inventoryGhost ||
		review[0].Login != "login" || review[0].Room != "!dm:example.invalid" || review[0].Peer != "123@s.whatsapp.net" {
		t.Fatal("untrusted devices were approved or the review lacked exact route candidates", e)
	}

}

type routedInventoryFixture map[string][]byte

func (f routedInventoryFixture) JoinedRooms(context.Context) ([]string, error) {
	var rooms []string
	for room := range f {
		rooms = append(rooms, room)
	}
	return rooms, nil
}
func (f routedInventoryFixture) RoomState(_ context.Context, room string) ([]byte, error) {
	if f[room] == nil {
		return nil, errConfig
	}
	return f[room], nil
}

func TestLegacyCompatibilityKeepsPolicyRestrictedIdentityWithoutRequiringDeviceCacheInEveryRoom(t *testing.T) {
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "bridge.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE portal(bridge_id TEXT,id TEXT,receiver TEXT,mxid TEXT,room_type TEXT,other_user_id TEXT,user_blocked BOOLEAN);
		CREATE TABLE user_login(bridge_id TEXT,id TEXT,user_mxid TEXT);
		CREATE TABLE user_portal(bridge_id TEXT,user_mxid TEXT,login_id TEXT,portal_id TEXT,portal_receiver TEXT);
		INSERT INTO user_login VALUES ('','login',?);
		INSERT INTO portal VALUES
		 ('','123@s.whatsapp.net','login','!one:example.invalid','dm','123',false),
		 ('','456@s.whatsapp.net','login','!two:example.invalid','dm','456',false),
		 ('','789@s.whatsapp.net','login','!blocked:example.invalid','dm','789',false);`, inventoryHuman)
	if err != nil {
		t.Fatal(err)
	}
	room := func(ghost, jid string, level int) []byte {
		return []byte(portalStateFixture(t, false, func(state []map[string]any) []map[string]any {
			for _, event := range state {
				if event["type"] == "m.bridge" {
					event["content"].(map[string]any)["channel"] = map[string]string{"id": jid + "@s.whatsapp.net"}
				}
				if event["type"] == "m.room.member" && event["state_key"] == inventoryGhost {
					event["state_key"], event["sender"] = ghost, ghost
				}
			}
			return append(state, map[string]any{"type": "m.room.power_levels", "state_key": "", "sender": inventoryBot,
				"content": map[string]any{"events_default": level, "state_default": level, "users_default": 0}})
		}))
	}
	g2, g3 := "@whatsapp_456:example.invalid", "@whatsapp_789:example.invalid"
	ready := []legacyReadyPair{{User: inventoryGhost, Device: "OLD1"}, {User: g2, Device: "OLD2"}, {User: g3, Device: "OLD3"}}
	rooms := routedInventoryFixture{
		"!one:example.invalid":     room(inventoryGhost, "123", 0),
		"!two:example.invalid":     room(g2, "456", 0),
		"!blocked:example.invalid": room(g3, "789", 100),
	}
	var review []legacyReviewRoute
	ops := legacyInventoryOps{db: db, matrix: rooms, preserveCurrentRestrictions: true, review: &review,
		reviewProgress: map[string]legacyReviewProgress{},
		ghostForID: func(id string) (string, bool) {
			g, ok := map[string]string{"123": inventoryGhost, "456": g2, "789": g3}[id]
			return g, ok
		},
		masters: func(_ context.Context, pair legacyReadyPair) (string, error) {
			if pair.User == g3 {
				t.Fatal("a restricted profile's credentials were considered for issuance")
			}
			return "synthetic-own-master", nil
		},
		deviceIDs: func(_ context.Context, pair legacyReadyPair, _ string) ([]string, error) {
			if pair.User == inventoryGhost {
				return []string{"EXACT-DEVICE"}, nil
			}
			return nil, nil
		},
		pins: func(_ context.Context, pair legacyReadyPair, user, device string) (trust.LegacyPin, error) {
			if pair.User != inventoryGhost {
				t.Fatal("cache-only device witness moved between native stores")
			}
			return trust.LegacyPin{User: user, Device: device, Master: "synthetic-owner-root", OwnerCrossSigned: true}, nil
		},
	}
	base := issuePlan{MatrixServer: "example.invalid"}
	ns := func(user string) bool { return user == inventoryGhost || user == g2 || user == g3 }
	p, a, err := discoverLegacyPlans(context.Background(), base, ready, inventoryBot, ns, ops)
	if err != nil || len(p.Profiles) != 2 || len(p.PreservedNative) != 1 ||
		p.PreservedNative[0].User != g3 || p.PreservedNative[0].Reason != "room_call_permissions" ||
		len(a.Devices) != 1 || len(a.Routes) != 2 || len(a.OwnerCandidates) != 4 {
		t.Fatalf("observed eligibility or preserved state changed: %v", err)
	}
	for _, candidate := range a.OwnerCandidates {
		if candidate.Device != "" || candidate.Ghost == g3 || candidate.User != inventoryHuman {
			t.Fatal("a restricted route or unproved exact device was proposed")
		}
	}
}
