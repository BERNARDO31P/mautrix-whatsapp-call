//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
)

func TestRuntimeStateLeaseIsExclusiveWithoutOverwritingAnotherOwner(t *testing.T) {
	d := t.TempDir()
	if e := os.Chmod(d, 0700); e != nil {
		t.Fatal(e)
	}
	a, e := openStateLease(d)
	if e != nil || !a.Live() {
		t.Fatal(e)
	}
	defer a.Close()
	if other, e := openStateLease(d); e == nil || other != nil {
		t.Fatal("opened two owners for one device/inbox namespace")
	}
	if e = a.Close(); e != nil {
		t.Fatal(e)
	}
	b, e := openStateLease(d)
	if e != nil || !b.Live() {
		t.Fatal("released state lease not reusable", e)
	}
	defer b.Close()
}

func TestPrivateConfigurationAndApprovalDoNotFollowSymlinks(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "private.json")
	if e := os.WriteFile(p, []byte(`{"revision":1,"devices":[],"routes":[]}`), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e := readPolicy(p); e != nil {
		t.Fatal(e)
	}
	alias := filepath.Join(d, "alias")
	if e := os.Symlink(p, alias); e != nil {
		t.Fatal(e)
	}
	if _, e := readPolicy(alias); e == nil {
		t.Fatal("approval symlink accepted")
	}
	if e := os.Chmod(p, 0644); e != nil {
		t.Fatal(e)
	}
	if _, e := readPolicy(p); e == nil {
		t.Fatal("publicly readable approval file accepted")
	}
}

func TestApprovalRevisionRevokesLiveGrantWithoutDisablingScopedCleanup(t *testing.T) {
	ctx := context.Background()
	lookup := workeripc.BridgeRoomRoute{Login: "local-login", Ghost: "@ghost:local.example", Room: "!room:local.example",
		Slot: "m.call#room", User: "@user:local.example", Direction: "incoming", Provider: "provider", Device: ""}
	canonical := lookup
	canonical.Device = "approved"
	var p policyStore
	one := &installedPolicy{revision: 1, routes: map[workeripc.BridgeRoomRoute]workeripc.BridgeRoomRoute{lookup: canonical}}
	p.current.Store(one)
	allowed, e := p.authorize(ctx, lookup)
	if e != nil || allowed.Route != canonical || !allowed.Current() {
		t.Fatal(allowed.Route, e)
	}
	other := lookup
	other.Room = "!foreign:local.example"
	if _, e = p.authorize(ctx, other); e == nil {
		t.Fatal("approval reused for another portal")
	}
	p.current.Store(&installedPolicy{revision: 2})
	if allowed.Current() || !allowed.CleanupCurrent() {
		t.Fatal("revoked policy retained call authority or disabled exact cleanup")
	}
}

func TestProvisioningIdentityCannotBeReboundOrAdoptUnownedCrypto(t *testing.T) {
	dir := t.TempDir()
	d := deviceConfig{User: "@ghost:example.invalid", Device: "GO", FallbackDevice: "RUST",
		Account: "go-enrollment", ApprovedMaster: "approved-key"}
	if e := bindDeviceDirectory(dir, d, true); e != nil {
		t.Fatal(e)
	}
	if e := bindDeviceDirectory(dir, d, false); e != nil {
		t.Fatal(e)
	}
	other := d
	other.Account = "renamed-store"
	if e := bindDeviceDirectory(dir, other, true); e == nil {
		t.Fatal("changed storage namespace reused original device binding")
	}
	if e := bindDeviceDirectory(dir, d, false); e != nil {
		t.Fatal("original binding overwritten", e)
	}
	existing := t.TempDir()
	if e := os.WriteFile(filepath.Join(existing, "crypto.sqlite"), []byte("other account"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := bindDeviceDirectory(existing, d, true); e == nil {
		t.Fatal("provisioner adopted credentials without a prepared identity marker")
	}
}

func TestGroupPublisherPolicyPinsPortalProviderAndPreparedDevice(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "private.json")
	route := allowedRoute{Login: "login", Ghost: "@bot:example.org", Bot: "@bot:example.org", Room: "!room:example.org",
		Slot: "m.call#room", User: "@human:example.org", Device: "H", Provider: "123@g.us", Group: true, Direction: "incoming"}
	entry := allowedGroupPublisher{Login: route.Login, Room: route.Room, Slot: route.Slot, GroupJID: route.Provider,
		ProviderUser: "555@s.whatsapp.net", Ghost: "@ghost:example.org", MatrixDevice: "GO"}
	d := policyDocument{Revision: 1, Routes: []allowedRoute{route}, GroupPublishers: []allowedGroupPublisher{entry}, Devices: []trustEntry{
		{User: route.User, Device: "H", Signed: json.RawMessage("{}"), DirectVerified: true},
		{User: entry.Ghost, Device: "GO", Signed: json.RawMessage("{}"), DirectVerified: true},
		{User: entry.Ghost, Device: "OTHER", Signed: json.RawMessage("{}"), DirectVerified: true},
	}}
	write := func() {
		t.Helper()
		data, e := json.Marshal(d)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, data, 0600); e != nil {
			t.Fatal(e)
		}
	}
	write()
	initial, e := readPolicy(path)
	if e != nil {
		t.Fatal(e)
	}
	var state policyStore
	state.current.Store(initial)
	want := entry.exact()
	want.MatrixDevice = ""
	approval, e := state.authorizeGroupPublisher(ctx, want)
	if e != nil || approval.Principal != entry.exact() || !approval.Current() {
		t.Fatalf("independently prepared profile not authorized: %v", e)
	}
	foreign := want
	foreign.GroupJID = "999@g.us"
	if _, e = state.authorizeGroupPublisher(ctx, foreign); e == nil {
		t.Fatal("participant was authorized in another group")
	}
	d.GroupPublishers[0].MatrixDevice = "OTHER"
	write()
	replaced, e := readPolicy(path)
	if e != nil || equalPolicy(initial, replaced) {
		t.Fatalf("same revision silently reused when group profile pin changed: %v", e)
	}
	state.current.Store(replaced)
	if approval.Current() {
		t.Fatal("retired group approval remained current")
	}
	d.GroupPublishers[0].Ghost, d.GroupPublishers[0].MatrixDevice = route.User, "H"
	write()
	if _, e = readPolicy(path); e == nil {
		t.Fatal("human was accepted as an independent provider publisher")
	}
}

func TestWorkerSocketContractSeparatesCryptoStateAndSharedRuntime(t *testing.T) {
	base := t.TempDir()
	state := filepath.Join(base, "state")
	private := config{StateDir: state, Socket: filepath.Join(state, "private.sock")}
	if !private.socketContract() {
		t.Fatal("legacy same-owner test mode changed")
	}
	shared := config{StateDir: state, Socket: filepath.Join(base, "run", "worker.sock"),
		SocketPolicy: &workeripc.LocalWorkerSocketPolicy{GroupID: 29319, BridgeUID: 1001}}
	if !shared.socketContract() {
		t.Fatal("guarded distinct connector volume was refused")
	}
	bad := shared
	for _, path := range []string{private.Socket, filepath.Join(state, "nested", "worker.sock"), filepath.Join(base, "worker.sock"), "relative.sock"} {
		bad.Socket = path
		if bad.socketContract() {
			t.Fatal("overlapping or unqualified private/shared configuration was accepted:", path)
		}
	}
	path := filepath.Join(base, "worker.json")
	shared.ApprovalFile = filepath.Join(base, "approvals")
	shared.ServerName, shared.Homeserver = "example.invalid", "https://example.invalid"
	raw, e := json.Marshal(shared)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(path, raw, 0600); e != nil {
		t.Fatal(e)
	}
	if endpoint, e := configuredHealthSocket(path, ""); e != nil || endpoint != shared.Socket {
		t.Fatal("health check didn't select the same exact configured endpoint:", e)
	}
	if _, e = configuredHealthSocket(path, private.Socket); e == nil {
		t.Fatal("health could accidentally probe a different worker")
	}
}

func TestIncomingPolicyRetainsMultipleExactExpectedDevicesWithoutAddingOthers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "policy.json")
	a := allowedRoute{Login: "login", Ghost: "@ghost:example.org", Room: "!room:example.org", Slot: "m.call#room",
		User: "@human:example.org", Device: "A", Provider: "123@s.whatsapp.net", Direction: "incoming"}
	b := a
	b.Device = "B"
	p := policyDocument{Revision: 1, Routes: []allowedRoute{b, a}, Devices: []trustEntry{
		{User: a.User, Device: a.Device, Signed: json.RawMessage("{}"), DirectVerified: true},
		{User: b.User, Device: b.Device, Signed: json.RawMessage("{}"), DirectVerified: true},
	}}
	raw, e := json.Marshal(p)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(path, raw, 0600); e != nil {
		t.Fatal(e)
	}
	policy, e := readPolicy(path)
	if e != nil {
		t.Fatal(e)
	}
	var store policyStore
	store.current.Store(policy)
	initial := a.exact()
	initial.Device = ""
	chosen, e := store.authorize(context.Background(), initial)
	if e != nil || len(chosen.IncomingDevices) != 2 || chosen.IncomingDevices[0] != "A" || chosen.IncomingDevices[1] != "B" {
		t.Fatal("incoming route lost approved sibling device or introduced an unknown one:", e)
	}
	single, e := store.authorize(context.Background(), b.exact())
	if e != nil || single.Route.Device != "B" || len(single.IncomingDevices) != 0 {
		t.Fatal("exact device request was widened", e)
	}
	initial.Device = "C"
	if _, e = store.authorize(context.Background(), initial); e == nil {
		t.Fatal("unapproved fallback route authorized another device")
	}
}
