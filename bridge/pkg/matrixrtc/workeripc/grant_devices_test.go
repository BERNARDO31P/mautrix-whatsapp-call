//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

func TestGoGrantDeviceTrustIsExactAndRevocable(t *testing.T) {
	ctx := context.Background()
	route := BridgeRoomRoute{Login: "login", Ghost: "@ghost:test.invalid", Room: "!r:test.invalid", Slot: "m.call#room",
		User: "@owner:test.invalid", Bot: "@bot:test.invalid", Provider: "123@s.whatsapp.net", Direction: "incoming"}
	alive := true
	a := trust.ValidatedDevice{User: route.User, Device: "A", SignedDevice: []byte("validated-a"), DirectlyVerified: true}
	b := trust.ValidatedDevice{User: route.User, Device: "B", SignedDevice: []byte("validated-b"), OwnerCrossSigned: true}
	grant := GoBridgeRoomGrant{
		Route: route, IncomingDevices: []string{"B", "A"}, BoundDevices: []trust.ValidatedDevice{a, b},
		Current: func() bool { return alive }, CleanupCurrent: func() bool { return true },
	}
	grant.Route.Device = "A"
	audience, ok := grant.deviceAudience(route)
	if !ok {
		t.Fatal("test grant was invalid")
	}
	// Passing no fallback confirms this grant is self-contained.
	store, err := deviceStoreForGrant(nil, route, grant, audience)
	if err != nil {
		t.Fatal(err)
	}
	a.SignedDevice[0] = 'X'
	got, err := store.ReadValidatedDevice(ctx, route.User, "A")
	if err != nil || string(got.SignedDevice) != "validated-a" {
		t.Fatal("scope did not retain its validated copy", err)
	}
	got.SignedDevice[0] = 'X'
	got, err = store.ReadValidatedDevice(ctx, route.User, "A")
	if err != nil || string(got.SignedDevice) != "validated-a" {
		t.Fatal("mutable record escaped the scoped store", err)
	}
	for _, invalid := range [][2]string{{"@someone:test.invalid", "A"}, {route.User, "C"}} {
		if _, err := store.ReadValidatedDevice(ctx, invalid[0], invalid[1]); !errors.Is(err, trust.ErrUntrusted) {
			t.Fatal("scoped grant authorized a different caller or device")
		}
	}
	changed := route
	changed.Room = "!different:test.invalid"
	if _, err := deviceStoreForGrant(nil, changed, grant, audience); err == nil {
		t.Fatal("matching caller and device could reuse the grant in a different room")
	}
	grant.BoundDevices[1].Device = "A"
	if _, err := deviceStoreForGrant(nil, route, grant, audience); err == nil {
		t.Fatal("duplicate device record could replace a verified audience member")
	}
	alive = false
	if _, err := store.ReadValidatedDevice(ctx, route.User, "A"); !errors.Is(err, trust.ErrUntrusted) {
		t.Fatal("grant trust survived revocation")
	}
}
