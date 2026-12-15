//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

func TestLegacyTrustNeverBecomesGlobalAcrossProfilesOrLinks(t *testing.T) {
	caller, device, ghost := "@caller:example.invalid", "PHONE", "@ghost:example.invalid"
	route := allowedRoute{Login: "login", Ghost: ghost, Room: "!dm:example.invalid", Slot: "m.call#room", User: caller, Device: device,
		Bot: "@bot:example.invalid", Provider: "1@s.whatsapp.net", Direction: "outgoing"}
	scope := legacyDeviceScope{Login: route.Login, Ghost: ghost}
	doc := policyDocument{Revision: 1, Devices: []trustEntry{{User: caller, Device: device, Signed: json.RawMessage("{}"), DirectVerified: true,
		LegacyScopes: []legacyDeviceScope{scope}}}, Routes: []allowedRoute{route}}
	parse := func(doc policyDocument) (*installedPolicy, error) {
		raw, e := json.Marshal(doc)
		if e != nil {
			t.Fatal(e)
		}
		return parseInstalledPolicy(raw)
	}
	p, e := parse(doc)
	if e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	var store policyStore
	store.current.Store(p)
	if _, e := store.ReadValidatedDevice(ctx, caller, device); !errors.Is(e, trust.ErrUntrusted) {
		t.Fatal("automigrated trust readable without a profile")
	}
	for _, s := range []legacyDeviceScope{{scope.Login, "@other:example.invalid"}, {"other-login", scope.Ghost}} {
		r := profileDevicePolicy{pins: &store, scope: s}
		if _, e := r.ReadValidatedDevice(ctx, caller, device); !errors.Is(e, trust.ErrUntrusted) {
			t.Fatal("automigrated trust crossed profiles")
		}
	}
	valid := profileDevicePolicy{pins: &store, scope: scope}
	if got, e := valid.ReadValidatedDevice(ctx, caller, device); e != nil || !got.DirectlyVerified {
		t.Fatal("exact scoped trust denied", e)
	}
	if _, e := store.authorize(ctx, route.exact()); e != nil {
		t.Fatal("exact installed route denied", e)
	}
	link := allowedCallLink{Login: "login", Bot: route.Bot, User: caller, Device: device}
	doc.CallLinks = []allowedCallLink{link}
	if _, e := parse(doc); e == nil {
		t.Fatal("scoped legacy trust became a dynamic call-link approval")
	}
	doc.CallLinks = nil
	doc.Routes[0].Ghost = "@other:example.invalid"
	if _, e := parse(doc); e == nil {
		t.Fatal("route accepted trust captured by another ghost")
	}
	doc.Routes[0] = route
	doc.Devices[0].LegacyScopes = nil
	manual, e := parse(doc)
	if e != nil || equalPolicy(p, manual) {
		t.Fatal("policy equality ignored expanded trust scope", e)
	}
}
