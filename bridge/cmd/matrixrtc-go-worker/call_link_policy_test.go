//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
)

func TestReservedCallLinkRoomsBindOnlyThePinnedOutgoingPrincipal(t *testing.T) {
	fixture := []byte(`{
		"revision":7,
		"devices":[{"user_id":"@caller:example.org","device_id":"H","signed_device":{},"owner_cross_signed":true}],
		"routes":[],
		"call_links":[{"login_id":"L","bridge_bot_mxid":"@bot:example.org","expected_user_mxid":"@caller:example.org","expected_device":"H"}]
	}`)
	p, e := parseInstalledPolicy(fixture)
	if e != nil {
		t.Fatal("a finite call-link principal could not be installed", e)
	}
	var policies policyStore
	policies.current.Store(p)
	req := workeripc.BridgeRoomRoute{Login: "L", Ghost: "@bot:example.org", Bot: "@bot:example.org",
		User: "@caller:example.org", Device: "H", Room: "!fresh:example.org", Slot: "m.call#room",
		Provider: "call-link", Direction: "outgoing"}
	g, e := policies.authorize(context.Background(), req)
	if e != nil || g.Route != req || g.Current == nil || !g.Current() || len(g.IncomingDevices) != 0 {
		t.Fatal("a fresh room did not resolve to the exact approved provisional caller", e)
	}
	for _, change := range []func(*workeripc.BridgeRoomRoute){
		func(r *workeripc.BridgeRoomRoute) { r.Login = "other" },
		func(r *workeripc.BridgeRoomRoute) { r.Device = "other" },
		func(r *workeripc.BridgeRoomRoute) { r.User = "@other:example.org" },
		func(r *workeripc.BridgeRoomRoute) { r.Ghost = "@other:example.org" },
		func(r *workeripc.BridgeRoomRoute) { r.Room = "" },
		func(r *workeripc.BridgeRoomRoute) { r.Slot = "m.call#other" },
		func(r *workeripc.BridgeRoomRoute) { r.Provider = "12345@g.us" },
		func(r *workeripc.BridgeRoomRoute) { r.Group = true },
		func(r *workeripc.BridgeRoomRoute) { r.Direction = "incoming" },
	} {
		bad := req
		change(&bad)
		if _, err := policies.authorize(context.Background(), bad); err == nil {
			t.Fatalf("call-link grant widened to %+v", bad)
		}
	}
	policies.current.Store(nil)
	if g.Current() {
		t.Fatal("revoked policy still authorized its temporary link room")
	}
}

func TestCallLinkOnlyPlanUsesPinnedKeysAndRequiresAProvisionedBot(t *testing.T) {
	f := migrationFixture(t)
	c := f.config
	c.SocketPolicy = &workeripc.LocalWorkerSocketPolicy{GroupID: 29319, BridgeUID: 1001}
	c.Profiles = []deviceConfig{f.device}
	user := "@caller:example.org"
	master, keys := exactOldSignedKeys(t, user, "H")
	plan := approvalPlan{Revision: 1, Devices: []approvalSeed{{User: user, Device: "H", Master: master}},
		CallLinks: []allowedCallLink{{Login: f.device.Login, Bot: f.device.User, User: user, Device: "H"}}}
	reads := 0
	query := func(_ context.Context, exact map[string]string) ([]byte, error) {
		reads++
		if len(exact) != 1 || exact[user] != "H" {
			t.Fatal("call-link lookup escaped the independently provided pin")
		}
		return []byte(keys), nil
	}
	b, e := compileApprovalPlan(context.Background(), c, plan, query)
	if e != nil || reads != 1 {
		t.Fatal("call-link-only setup did not compile one bounded query", e)
	}
	model, e := parseInstalledPolicy(b)
	if e != nil || len(model.callLinks) != 1 || len(model.routes) != 0 {
		t.Fatal("link principal became a general route", e)
	}
	if on, e := enabledCandidate(c, model); e != nil || !on.EnableCalls || on.EnableGroups {
		t.Fatal("call-link-only plan unexpectedly needs group mode", e)
	}
	plan.CallLinks[0].Bot = "@unprepared:example.org"
	if _, e = compileApprovalPlan(context.Background(), c, plan, query); e == nil || reads != 1 {
		t.Fatal("missing bot reached a homeserver query")
	}
}
