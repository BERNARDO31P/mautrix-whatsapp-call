//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/crypto/canonicaljson"
)

type ownerRouteQuery func(context.Context, string) ([]byte, error)

func (q ownerRouteQuery) QueryDeviceKeys(ctx context.Context, user string) ([]byte, error) {
	return q(ctx, user)
}

func testOwnerRouteKeys(t *testing.T, user string) ([]byte, string) {
	t.Helper()
	private := func(n byte) ed25519.PrivateKey {
		return ed25519.NewKeyFromSeed(bytes.Repeat([]byte{n}, ed25519.SeedSize))
	}
	pub := func(k ed25519.PrivateKey) string {
		return base64.RawStdEncoding.EncodeToString(k.Public().(ed25519.PublicKey))
	}
	master, self, own := private(1), private(2), private(3)
	sign := func(v map[string]any, keys map[string]ed25519.PrivateKey) {
		body, err := canonicaljson.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		signatures := map[string]string{}
		for id, key := range keys {
			signatures["ed25519:"+id] = base64.RawStdEncoding.EncodeToString(ed25519.Sign(key, body))
		}
		v["signatures"] = map[string]any{user: signatures}
	}
	root := map[string]any{"user_id": user, "usage": []string{"master"}, "keys": map[string]string{"ed25519:" + pub(master): pub(master)}}
	sub := map[string]any{"user_id": user, "usage": []string{"self_signing"}, "keys": map[string]string{"ed25519:" + pub(self): pub(self)}}
	sign(sub, map[string]ed25519.PrivateKey{pub(master): master})
	dev := map[string]any{"user_id": user, "device_id": "D", "keys": map[string]string{
		"ed25519:D": pub(own), "curve25519:D": base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{4}, 32)),
	}}
	sign(dev, map[string]ed25519.PrivateKey{"D": own, pub(self): self})
	raw, err := json.Marshal(map[string]any{"device_keys": map[string]any{user: map[string]any{"D": dev}},
		"master_keys": map[string]any{user: root}, "self_signing_keys": map[string]any{user: sub}})
	if err != nil {
		t.Fatal(err)
	}
	return raw, pub(master)
}

func TestResolveOwnerRoutePinsLiveDeviceOnlyAfterExactHostBinding(t *testing.T) {
	ctx := context.Background()
	scope := BridgeRoomRoute{Login: "login", Ghost: "@ghost:test.invalid", Room: "!somewhere:test.invalid", Slot: "m.call#room",
		User: "@caller:test.invalid", Bot: "@bot:test.invalid", Provider: "123@s.whatsapp.net", Direction: "incoming"}
	raw, master := testOwnerRouteKeys(t, scope.User)
	var queries int
	alive := true
	query := ownerRouteQuery(func(_ context.Context, user string) ([]byte, error) {
		queries++
		if user != scope.User {
			t.Fatalf("wrong user queried: %s", user)
		}
		return raw, nil
	})
	binding := OwnerRouteBinding{Route: scope, PinnedMaster: master,
		Current: func() bool { return alive }, CleanupCurrent: func() bool { return true }}
	wrong := scope
	wrong.Room = "!somewhere-else:test.invalid"
	if _, err := ResolveOwnerRoute(ctx, wrong, binding, query); err == nil || queries != 0 {
		t.Fatal("exact binding was not required before querying")
	}
	grant, err := ResolveOwnerRoute(ctx, scope, binding, query)
	if err != nil || grant.Route.Device != "D" || len(grant.IncomingDevices) != 1 || len(grant.BoundDevices) != 1 {
		t.Fatal("fresh independently anchored device did not resolve to exact incoming audience", err)
	}
	out := scope
	out.Direction = "outgoing"
	binding.Route.Direction = "outgoing"
	out.Device = "NEW"
	if _, err := ResolveOwnerRoute(ctx, out, binding, query); err == nil {
		t.Fatal("a device not returned by the exact key query was allowed")
	}
	out.Device = "D"
	grant, err = ResolveOwnerRoute(ctx, out, binding, query)
	if err != nil || grant.Route != out || len(grant.IncomingDevices) != 0 {
		t.Fatal("exact current outbound device was rejected", err)
	}
	changed := grant.BoundDevices[0]
	changed.SignedDevice = []byte(`{"device_id":"D","user_id":"@caller:test.invalid"}`)
	binding.Retained = map[string]trust.ValidatedDevice{"D": changed}
	if _, err := ResolveOwnerRoute(ctx, out, binding, query); err == nil {
		t.Fatal("owner signature replaced a changed retained key")
	}
	revoked := ownerRouteQuery(func(_ context.Context, _ string) ([]byte, error) {
		alive = false
		return raw, nil
	})
	if _, err := ResolveOwnerRoute(ctx, out, binding, revoked); err == nil {
		t.Fatal("a late query revived a revoked grant")
	}
}
