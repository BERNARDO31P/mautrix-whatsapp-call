//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
)

func TestShadowConfigurationUsesIssuedPathsAndCannotTurnCallsOn(t *testing.T) {
	v := migrationFixture(t)
	base := filepath.Dir(v.fallback)
	privateConfig := filepath.Join(base, "config")
	if e := os.Mkdir(privateConfig, 0700); e != nil {
		t.Fatal(e)
	}
	master, _ := exactOldSignedKeys(t, v.device.User, v.device.FallbackDevice)
	target := issueTarget{Login: v.device.Login, User: v.device.User, FallbackDevice: v.device.FallbackDevice, ApprovedMaster: master}
	p := issuePlan{GoState: v.config.StateDir, NativeState: v.fallback, Homeserver: "https://example.org",
		MatrixServer: "example.org", FocusServer: "example.org", Profiles: []issueTarget{target},
		Shadow: &shadowSettings{Socket: filepath.Join(base, "go-socket", "worker.sock"),
			SocketPolicy: &workeripc.LocalWorkerSocketPolicy{GroupID: 29319, BridgeUID: 1001},
			ReplayDir:    filepath.Join(v.fallback, "seen-calls"), ReplayRetentionDays: 120,
			ApprovalFile: filepath.Join(privateConfig, "approvals.json")}}
	h := sha256.Sum256([]byte(target.Login + "\x00" + target.User))
	account := hex.EncodeToString(h[:])
	folder := filepath.Join(p.GoState, "issuance", account)
	if e := os.MkdirAll(folder, 0700); e != nil {
		t.Fatal(e)
	}
	d := deviceConfig{Login: target.Login, User: target.User, Device: "GO1", FallbackDevice: target.FallbackDevice, Account: account,
		ApprovedMaster: master, TokenFile: filepath.Join(folder, "device-token"), PickleFile: filepath.Join(folder, "pickle-key")}
	record, e := json.Marshal(issuedProfile{Target: target, Home: p.Homeserver, Profile: d})
	if e != nil {
		t.Fatal(e)
	}
	for path, body := range map[string][]byte{d.TokenFile: []byte("SYNTHETIC-TOKEN"), d.PickleFile: []byte("SYNTHETIC-PICKLE"),
		filepath.Join(folder, "profile.json"): record} {
		if e := os.WriteFile(path, body, 0600); e != nil {
			t.Fatal(e)
		}
	}
	output := filepath.Join(privateConfig, "worker.json")
	if e = prepareShadowConfig(p, output); e != nil {
		t.Fatal(e)
	}
	result, e := loadConfig(output)
	if e != nil || result.EnableCalls || result.EnableGroups || result.ReplayRetentionDays != 120 ||
		len(result.Profiles) != 1 || result.Profiles[0] != d {
		t.Fatal("disabled shadow configuration did not preserve the exact migrated identity", e)
	}
	raw, e := os.ReadFile(output)
	if e != nil || strings.Contains(string(raw), "SYNTHETIC-") {
		t.Fatal("shadow configuration copied a secret instead of its private path")
	}
	if e := prepareShadowConfig(p, output); e == nil {
		t.Fatal("existing configuration was overwritten")
	}
}

func TestApprovalCompilerRequiresPreviouslyPinnedMasterAndNoSilentRouteExpansion(t *testing.T) {
	v := migrationFixture(t)
	c := v.config
	c.SocketPolicy = &workeripc.LocalWorkerSocketPolicy{GroupID: 29319, BridgeUID: 1001}
	c.Profiles = []deviceConfig{v.device}
	user := "@human:example.org"
	root, raw := exactOldSignedKeys(t, user, "AUTHOR")
	plan := approvalPlan{Revision: 3, Devices: []approvalSeed{{User: user, Device: "AUTHOR", Master: root}},
		Routes: []allowedRoute{{Login: v.device.Login, Room: "!existing:example.org", Slot: "m.call#room", Ghost: v.device.User,
			User: user, Device: "AUTHOR", Provider: "123@s.whatsapp.net", Direction: "incoming"}}}
	queries := 0
	query := func(_ context.Context, exact map[string]string) ([]byte, error) {
		queries++
		if len(exact) != 1 || exact[user] != "AUTHOR" {
			t.Fatal("approved projection escaped its exact query scope")
		}
		return []byte(raw), nil
	}
	got, e := compileApprovalPlan(context.Background(), c, plan, query)
	if e != nil || queries != 1 {
		t.Fatal("valid independent owner pin was not accepted:", e)
	}
	policy, e := parseInstalledPolicy(got)
	if e != nil || policy.devices[[2]string{user, "AUTHOR"}].MasterKey != root || len(policy.routes) != 1 {
		t.Fatal("generated policy lost its exact original owner or added routes", e)
	}
	on, e := enabledCandidate(c, policy)
	if e != nil || !on.EnableCalls || on.EnableGroups || c.EnableCalls {
		t.Fatal("enabled configuration converted the source shadow in place", e)
	}
	plan.Devices[0].Master, _ = exactOldSignedKeys(t, user, "AUTHOR")
	if wrong, e := compileApprovalPlan(context.Background(), c, plan, query); e == nil || wrong != nil {
		t.Fatal("compiler silently took the homeserver's unrelated master")
	}
}

func TestAggregateGroupCanActivateWithoutIndependentPublishers(t *testing.T) {
	v := migrationFixture(t)
	c := v.config
	c.SocketPolicy = &workeripc.LocalWorkerSocketPolicy{GroupID: 29319, BridgeUID: 1001}
	c.Profiles = []deviceConfig{v.device}
	for _, dir := range []string{"incoming", "outgoing"} {
		route := workeripc.BridgeRoomRoute{Login: v.device.Login, Ghost: v.device.User, Bot: v.device.User,
			Room: "!group:example.org", Slot: "m.call#room", User: "@human:example.org", Device: "H",
			Provider: "12345@g.us", Direction: dir, Group: true}
		p := &installedPolicy{routes: map[workeripc.BridgeRoomRoute]workeripc.BridgeRoomRoute{route: route}}
		on, e := enabledCandidate(c, p)
		if e != nil || !on.EnableCalls || on.EnableGroups {
			t.Errorf("%s aggregate group was not activated without independent mode: %v", dir, e)
		}
	}
}

func TestApprovalCompilerAllowsOrdinaryGroupsWithoutIndependentPublishers(t *testing.T) {
	v := migrationFixture(t)
	c := v.config
	c.SocketPolicy = &workeripc.LocalWorkerSocketPolicy{GroupID: 29319, BridgeUID: 1001}
	c.Profiles = []deviceConfig{v.device}
	caller := "@human:example.org"
	master, keys := exactOldSignedKeys(t, caller, "H")
	plan := approvalPlan{Revision: 1, Devices: []approvalSeed{{User: caller, Device: "H", Master: master}}}
	for _, dir := range []string{"incoming", "outgoing"} {
		plan.Routes = append(plan.Routes, allowedRoute{Login: v.device.Login, Ghost: v.device.User, Bot: v.device.User,
			Room: "!group:example.org", Slot: "m.call#room", User: caller, Device: "H", Provider: "12345@g.us",
			Direction: dir, Group: true})
	}
	data, e := compileApprovalPlan(context.Background(), c, plan, func(_ context.Context, exact map[string]string) ([]byte, error) {
		if len(exact) != 1 || exact[caller] != "H" {
			t.Fatal("query did not stay scoped to the exact approved member")
		}
		return []byte(keys), nil
	})
	if e != nil {
		t.Fatal("approval compiler tried to require independent group mode", e)
	}
	published, e := parseInstalledPolicy(data)
	if e != nil || len(published.routes) != 2 || len(published.publishers) != 0 {
		t.Fatal("compiled policy changed the audience or introduced an independent publisher", e)
	}
	if on, e := enabledCandidate(c, published); e != nil || !on.EnableCalls || on.EnableGroups {
		t.Fatal("verified aggregate-only approvals did not activate", e)
	}
}
