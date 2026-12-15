//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/migrationroute"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
	"golang.org/x/sys/unix"
)

func TestCollectLegacyPolicyUsingNativeSDKPublicRows(t *testing.T) {
	root := t.TempDir()
	native, goState := filepath.Join(root, "native"), filepath.Join(root, "go")
	hash := sha256.Sum256([]byte(inventoryGhost))
	folder := filepath.Join(native, "identities", hex.EncodeToString(hash[:]))
	crypto := filepath.Join(folder, "crypto")
	for _, name := range []string{crypto, goState} {
		if e := os.MkdirAll(name, 0700); e != nil {
			t.Fatal(e)
		}
	}
	type vector struct {
		Cipher        []byte          `json:"cipher"`
		DeviceRow     []byte          `json:"device_row"`
		IdentityRow   []byte          `json:"identity_row"`
		DeviceUserKey []byte          `json:"device_user_hash"`
		DeviceIDKey   []byte          `json:"device_id_hash"`
		IdentityKey   []byte          `json:"identity_user_hash"`
		User          string          `json:"user"`
		Device        string          `json:"id"`
		Fresh         json.RawMessage `json:"fresh_query"`
	}
	var v vector
	raw, e := os.ReadFile("../../pkg/matrixrtc/trust/testdata/legacy-sdk-0.20.0-public-vector.json")
	if e != nil || json.Unmarshal(raw, &v) != nil || len(v.Fresh) == 0 {
		t.Fatal("synthetic native SDK fixture unavailable", e)
	}
	path := filepath.Join(crypto, "matrix-sdk-crypto.sqlite3")
	db, e := sql.Open("sqlite3", path)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec(`CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB);
        CREATE TABLE device(user_id BLOB,device_id BLOB,data BLOB,PRIMARY KEY(user_id,device_id));
        CREATE TABLE identity(user_id BLOB PRIMARY KEY,data BLOB);`); e != nil {
		t.Fatal(e)
	}
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{"INSERT INTO kv VALUES ('version',?1),('cipher',?2)", []any{[]byte{19}, v.Cipher}},
		{"INSERT INTO device VALUES (?1,?2,?3)", []any{v.DeviceUserKey, v.DeviceIDKey, v.DeviceRow}},
		{"INSERT INTO identity VALUES (?1,?2)", []any{v.IdentityKey, v.IdentityRow}},
	} {
		if _, e = db.Exec(q.sql, q.args...); e != nil {
			t.Fatal(e)
		}
	}
	if e = db.Close(); e != nil {
		t.Fatal(e)
	}
	if e = os.Chmod(path, 0600); e != nil {
		t.Fatal(e)
	}
	var store unix.Stat_t
	if e = unix.Lstat(path, &store); e != nil {
		t.Fatal(e)
	}
	ready := nativeReadyIdentity{User: inventoryGhost, Device: "NATIVE"}
	ready.Store.Device = store.Dev
	ready.Store.Inode = store.Ino
	raw, e = json.Marshal(ready)
	if e != nil || os.WriteFile(filepath.Join(folder, "matrixrtc-ready-v1"), raw, 0600) != nil ||
		os.WriteFile(filepath.Join(folder, "recovery-key.txt"), []byte("synthetic-readable-stat-only"), 0600) != nil {
		t.Fatal("write ready source fixture", e)
	}
	bridge, e := sql.Open("sqlite3", filepath.Join(root, "bridge.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer bridge.Close()
	if _, e = bridge.Exec(`CREATE TABLE portal(bridge_id TEXT,id TEXT,receiver TEXT,mxid TEXT,room_type TEXT,other_user_id TEXT,user_blocked BOOLEAN);
		CREATE TABLE user_login(bridge_id TEXT,id TEXT,user_mxid TEXT);
		CREATE TABLE user_portal(bridge_id TEXT,user_mxid TEXT,login_id TEXT,portal_id TEXT,portal_receiver TEXT);
		INSERT INTO portal VALUES ('','123@s.whatsapp.net','login','!dm:example.invalid','dm','123',false);
		INSERT INTO user_login VALUES ('','login',?);`, v.User); e != nil {
		t.Fatal(e)
	}
	route := allowedRoute{Login: "login", Ghost: inventoryGhost, Room: "!dm:example.invalid", Slot: "m.call#room",
		User: v.User, Device: v.Device, Bot: inventoryBot, Provider: "123@s.whatsapp.net", Direction: "outgoing"}
	old := issuePlan{NativeState: native, GoState: goState, MatrixServer: "example.invalid",
		Profiles: []issueTarget{{Login: "login", User: inventoryGhost, FallbackDevice: "NATIVE"}}}
	cfg := config{StateDir: goState, SocketPolicy: &workeripc.LocalWorkerSocketPolicy{GroupID: 29319, BridgeUID: 2000}, Profiles: []deviceConfig{{Login: "login", User: inventoryGhost, FallbackDevice: "NATIVE", Device: "GO"}}}
	var keyReads int
	var captured []legacyTrustWitness
	var proved []migrationroute.BoundEvidence
	run := func(room string) ([]byte, error) {
		selected := route
		selected.Room = room
		evidence, witnesses, e := collectLegacyRouteEvidence(context.Background(), cfg, old, "", inventoryBot,
			func(u string) bool { return u == inventoryGhost }, func(other string) (string, bool) { return inventoryGhost, other == "123" }, bridge,
			func(_ context.Context, r string) ([]byte, error) {
				if r != route.Room {
					t.Fatal("read unconstrained Matrix room")
				}
				return []byte(portalStateFixture(t, false, func(state []map[string]any) []map[string]any {
					for _, event := range state {
						if event["type"] == "m.room.member" && event["state_key"] == inventoryHuman {
							event["state_key"], event["sender"] = v.User, v.User
						}
					}
					return state
				})), nil
			},
			func(_ context.Context, peers map[string]string) ([]byte, error) {
				keyReads++
				if len(peers) != 1 || peers[v.User] != v.Device {
					t.Fatal("read unconstrained Matrix device")
				}
				return v.Fresh, nil
			},
			[]byte("test-vector-no-real-data"), []allowedRoute{selected})
		if e != nil {
			return nil, e
		}
		if len(witnesses) != 1 || verifyLegacyTrustWitness(context.Background(), goState, native, witnesses[0]) != nil {
			t.Fatal("unmodified native source authority not recheckable")
		}
		captured = witnesses
		proved = evidence
		return compileMigratedRoutePolicy(cfg, 8, evidence)
	}
	policy, e := run(route.Room)
	if e != nil {
		t.Fatal("exact legacy migration readers did not create scoped policy", e)
	}
	var doc policyDocument
	if json.Unmarshal(policy, &doc) != nil || len(doc.Devices) != 1 || len(doc.Routes) != 1 || len(doc.Devices[0].LegacyScopes) != 1 ||
		doc.Devices[0].LegacyScopes[0].Ghost != inventoryGhost || doc.Routes[0] != route || keyReads != 1 {
		t.Fatal("unexpected imported proof or overbroad scope")
	}
	want, first := proved[0].Values()
	if !first.OwnerCrossSigned || first.MasterKey == "" {
		t.Fatal("public fixture needs a cross-signed caller anchor")
	}
	original := want
	// A second exact room for this approved Matrix caller has no cached
	// device in its ghost store. It cannot borrow the old room binding,
	// but can use the same pinned caller root once independently matched.
	want.Ghost, want.GhostDevice, want.Room, want.Peer = "@another:example.invalid", "NATIVE2", "!another:example.invalid", "456@s.whatsapp.net"
	cfg.Profiles = append(cfg.Profiles, deviceConfig{Login: want.Login, User: want.Ghost, FallbackDevice: want.GhostDevice, Device: "GO2"})
	scope := checkedLegacyPortal{binding: want,
		database:   migrationroute.BridgeEvidence{Selector: want.Selector, Peer: want.Peer, OtherUser: "456"},
		room:       migrationroute.RoomEvidence{Room: want.Room, Peer: want.Peer, Bot: want.Bot, Caller: want.Caller, Slot: want.Slot, DMGhosts: []string{want.Ghost}},
		ghostForID: func(other string) (string, bool) { return want.Ghost, other == "456" }}
	added, e := compileLegacyOwnerRoutes(context.Background(), cfg, policy, proved, []checkedLegacyPortal{scope})
	if e != nil || json.Unmarshal(added, &doc) != nil || len(doc.OwnerRoutes) != 1 ||
		doc.OwnerRoutes[0].Room != want.Room || doc.OwnerRoutes[0].Master != first.MasterKey ||
		len(doc.Routes) != 1 || doc.Routes[0].Room != original.Room {
		t.Fatal("independently matched room did not preserve scoped caller trust", e)
	}
	bad := scope
	bad.room.Room = original.Room
	if raw, err := compileLegacyOwnerRoutes(context.Background(), cfg, policy, proved, []checkedLegacyPortal{scope, bad}); err == nil || raw != nil {
		t.Fatal("a second room inherited the original room binding", err)
	}
	bad = scope
	bad.binding.Caller, bad.database.Caller, bad.room.Caller = "@unproved:example.invalid", "@unproved:example.invalid", "@unproved:example.invalid"
	if raw, err := compileLegacyOwnerRoutes(context.Background(), cfg, policy, proved, []checkedLegacyPortal{bad}); err == nil || raw != nil {
		t.Fatal("an independently matched room selected a caller with an unpinned root", err)
	}
	if partial, e := run("!other:example.invalid"); e == nil || partial != nil || keyReads != 1 {
		t.Fatal("unknown room broadened scope or triggered a keys query")
	}
	cfgDir := filepath.Join(root, "config")
	if e = os.Mkdir(cfgDir, 0700); e != nil {
		t.Fatal(e)
	}
	put := func(name string, raw []byte) string {
		t.Helper()
		p := filepath.Join(cfgDir, name)
		if e := os.WriteFile(p, raw, 0600); e != nil {
			t.Fatal(e)
		}
		return p
	}
	receipt, e := json.Marshal(captured)
	if e != nil {
		t.Fatal(e)
	}
	const pfile = `{"profiles":[]}`
	const afile = `{"routes":[]}`
	put("profiles.json", []byte(pfile))
	put("approval-plan.json", []byte(afile))
	put("approvals.json", policy)
	put(legacyTrustWitnessName, receipt)
	coverage, e := json.Marshal(nativeCoverageEvidence{
		Ready: []legacyReadyPair{{User: ready.User, Device: ready.Device}}, Profiles: fullDigest([]byte(pfile)),
		Approvals: fullDigest([]byte(afile)), Installed: fullDigest(policy), LegacyTrust: fullDigest(receipt),
	})
	if e != nil {
		t.Fatal(e)
	}
	driver := dockerCutoverDriver{p: dockerCutoverPlan{NativeCoverage: put("native-migration-coverage.json", coverage)},
		overlay: composeCutoverPlan{ConfigDir: cfgDir, NativeState: native, GoState: goState, LegacyTrust: true}}
	if e = driver.checkNativeCoverage(context.Background()); e != nil {
		t.Fatal("unchanged legacy trust did not pass late cutover check", e)
	}
	// The same deployment now also preserves a deliberately restricted
	// native identity without issuing a Go device or authorizing a route.
	inactive := preservedNativeIdentity{legacyReadyPair: legacyReadyPair{User: "@blocked:example.invalid", Device: "BLOCKED"}, Reason: "room_call_permissions"}
	for _, row := range []legacyReadyPair{{User: want.Ghost, Device: want.GhostDevice}, inactive.legacyReadyPair} {
		sum := sha256.Sum256([]byte(row.User))
		dir := filepath.Join(native, "identities", hex.EncodeToString(sum[:]))
		if e := os.Mkdir(dir, 0700); e != nil {
			t.Fatal(e)
		}
		marker, e := json.Marshal(nativeReadyIdentity{User: row.User, Device: row.Device})
		if e != nil || os.WriteFile(filepath.Join(dir, "matrixrtc-ready-v1"), marker, 0600) != nil {
			t.Fatal("could not create fixture marker")
		}
	}
	old.Profiles = append(old.Profiles, issueTarget{User: want.Ghost, Login: want.Login, FallbackDevice: want.GhostDevice})
	old.PreservedNative = []preservedNativeIdentity{inactive}
	profileBytes, e := json.Marshal(old)
	if e != nil {
		t.Fatal(e)
	}
	put("profiles.json", profileBytes)
	put("approvals.json", added)
	preservedCoverage := nativeCoverageEvidence{
		Ready: []legacyReadyPair{{User: ready.User, Device: ready.Device},
			{User: want.Ghost, Device: want.GhostDevice}, inactive.legacyReadyPair},
		Profiles: fullDigest(profileBytes), Approvals: fullDigest([]byte(afile)), Installed: fullDigest(added),
		LegacyTrust: fullDigest(receipt), PreserveCurrentRestrictions: true,
	}
	coverage, e = json.Marshal(preservedCoverage)
	if e != nil {
		t.Fatal(e)
	}
	put("native-migration-coverage.json", coverage)
	if e = driver.checkNativeCoverage(context.Background()); e != nil {
		t.Fatal("owner evidence plus explicit preserved state failed late preflight", e)
	}
	var blocked policyDocument
	if e = json.Unmarshal(added, &blocked); e != nil {
		t.Fatal(e)
	}
	blocked.OwnerRoutes[0].Master = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	tamper, e := json.Marshal(blocked)
	if e != nil {
		t.Fatal(e)
	}
	put("approvals.json", tamper)
	tamperedCoverage := preservedCoverage
	tamperedCoverage.Installed = fullDigest(tamper)
	tamperSeal, e := json.Marshal(tamperedCoverage)
	if e != nil {
		t.Fatal(e)
	}
	put("native-migration-coverage.json", tamperSeal)
	if e = driver.checkNativeCoverage(context.Background()); e == nil {
		t.Fatal("recomputed policy digest was accepted without the anchored caller master")
	}
	put("approvals.json", added)
	put("native-migration-coverage.json", coverage)
	write, e := sql.Open("sqlite3", path)
	if e != nil {
		t.Fatal(e)
	}
	defer write.Close()
	if _, e = write.Exec("DELETE FROM identity"); e != nil {
		t.Fatal(e)
	}
	if e = driver.checkNativeCoverage(context.Background()); e == nil {
		t.Fatal("removed trust did not stop cutover")
	}
}
