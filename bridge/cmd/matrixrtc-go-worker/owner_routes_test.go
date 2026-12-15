//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"
)

func TestOwnerPolicyRequiresExactBindingsAndPreparedProfile(t *testing.T) {
	root := base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
	entry := installedOwnerRoute{allowedRoute: allowedRoute{Login: "login", Ghost: "@ghost:test.invalid",
		Room: "!room:test.invalid", Slot: "m.call#room", User: "@human:test.invalid", Bot: "@bot:test.invalid",
		Provider: "123@s.whatsapp.net", Direction: "outgoing"}, Master: root}
	decode := func(routes ...installedOwnerRoute) (*installedPolicy, error) {
		out, err := json.Marshal(policyDocument{Revision: 1, OwnerRoutes: routes})
		if err != nil {
			t.Fatal(err)
		}
		return parseInstalledPolicy(out)
	}
	ok, err := decode(entry)
	if err != nil || len(ok.ownerRoutes) != 1 {
		t.Fatal("exact owner route was rejected", err)
	}
	for _, alter := range []func(*installedOwnerRoute){
		func(e *installedOwnerRoute) { e.Master = "not-a-key" },
		func(e *installedOwnerRoute) { e.Slot = "m.call#other" },
		func(e *installedOwnerRoute) { e.Room = "!*" },
		func(e *installedOwnerRoute) { e.Provider = "call-link" },
		func(e *installedOwnerRoute) { e.Device = "*" },
		func(e *installedOwnerRoute) { e.Ghost = e.Bot },
		func(e *installedOwnerRoute) { e.User = e.Ghost },
		func(e *installedOwnerRoute) { e.Group = true },
	} {
		changed := entry
		alter(&changed)
		if _, err = decode(changed); err == nil {
			t.Fatalf("invalid scope accepted: %#v", changed)
		}
	}
	if _, err = decode(entry, entry); err == nil {
		t.Fatal("a duplicate owner route was accepted")
	}
	var policy policyStore
	policy.current.Store(ok)
	want := entry.exact()
	want.Room = "!other:test.invalid"
	if _, err := policy.authorizeProfileRoute(context.Background(), want, nil); err == nil {
		t.Fatal("same owner could reuse the anchor across rooms")
	}
}
