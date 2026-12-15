package migrationroute

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

func candidateFixture(t *testing.T, group bool) (Candidate, BridgeEvidence, RoomEvidence, GhostPin, []byte) {
	t.Helper()
	db, _, _ := bridgeFixture(t)
	want := Candidate{
		Selector: Selector{Room: "!dm:example.invalid", Login: "primary", Caller: "@caller:example.invalid", Direction: "outgoing"},
		Peer:     "123@s.whatsapp.net", Bot: "@bot:example.invalid", Ghost: "@ghost_123:example.invalid",
		GhostDevice: "GHOST", Slot: "m.call#room", Device: "DEVICE",
	}
	if group {
		want.Room = "!group:example.invalid"
		want.Peer = "111@g.us"
		want.Ghost = want.Bot
		want.Group = true
	}
	bridge, err := ReadBridgeEvidence(context.Background(), db, want.Selector)
	if err != nil {
		t.Fatal(err)
	}
	room := RoomEvidence{Room: want.Room, Peer: want.Peer, Bot: want.Bot, Caller: want.Caller, Slot: want.Slot, Group: group}
	if !group {
		room.DMGhosts = []string{want.Ghost}
	}
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
	public := base64.RawStdEncoding
	signing := public.EncodeToString(priv.Public().(ed25519.PublicKey))
	identity := public.EncodeToString(bytes.Repeat([]byte{8}, 32))
	bare := map[string]any{"user_id": want.Caller, "device_id": want.Device,
		"keys": map[string]string{"ed25519:" + want.Device: signing, "curve25519:" + want.Device: identity}}
	body, err := json.Marshal(bare)
	if err != nil {
		t.Fatal(err)
	}
	bare["signatures"] = map[string]any{want.Caller: map[string]string{"ed25519:" + want.Device: public.EncodeToString(ed25519.Sign(priv, body))}}
	fresh, err := json.Marshal(map[string]any{"device_keys": map[string]any{want.Caller: map[string]any{want.Device: bare}}})
	if err != nil {
		t.Fatal(err)
	}
	saved := GhostPin{Ghost: want.Ghost, GhostDevice: want.GhostDevice,
		Pin: trust.LegacyPin{User: want.Caller, Device: want.Device, Signing: signing, Identity: identity, DirectlyVerified: true}}
	return want, bridge, room, saved, fresh
}

func TestOnlyExactIndependentEvidenceBindsLegacyCaller(t *testing.T) {
	resolveGhost := func(other string) (string, bool) { return "@ghost_" + other + ":example.invalid", other == "123" }
	for _, group := range []bool{false, true} {
		want, bridge, room, saved, fresh := candidateFixture(t, group)
		proof, err := BindExact(context.Background(), want, bridge, room, saved, resolveGhost, fresh)
		if err != nil || proof.candidate != want || !proof.deviceTrust.DirectlyVerified {
			t.Fatal("exact independent evidence rejected", err)
		}
		for _, tc := range []struct {
			name   string
			change func(*BridgeEvidence, *RoomEvidence, *GhostPin)
		}{
			{"wrong bridge login", func(b *BridgeEvidence, _ *RoomEvidence, _ *GhostPin) { b.Login = "alt" }},
			{"wrong bridge direction", func(b *BridgeEvidence, _ *RoomEvidence, _ *GhostPin) { b.Direction = "incoming" }},
			{"wrong connected peer", func(b *BridgeEvidence, _ *RoomEvidence, _ *GhostPin) { b.Peer = "777@s.whatsapp.net" }},
			{"wrong room", func(_ *BridgeEvidence, r *RoomEvidence, _ *GhostPin) { r.Room = "!other:example.invalid" }},
			{"wrong room peer", func(_ *BridgeEvidence, r *RoomEvidence, _ *GhostPin) { r.Peer = "777@s.whatsapp.net" }},
			{"wrong room caller", func(_ *BridgeEvidence, r *RoomEvidence, _ *GhostPin) { r.Caller = "@other:example.invalid" }},
			{"wrong room slot", func(_ *BridgeEvidence, r *RoomEvidence, _ *GhostPin) { r.Slot = "m.call#other" }},
			{"wrong group kind", func(_ *BridgeEvidence, r *RoomEvidence, _ *GhostPin) { r.Group = !r.Group }},
			{"matching keys in different ghost store", func(_ *BridgeEvidence, _ *RoomEvidence, p *GhostPin) { p.Ghost = "@otherghost:example.invalid" }},
			{"matching keys in replaced ghost device", func(_ *BridgeEvidence, _ *RoomEvidence, p *GhostPin) { p.GhostDevice = "REPLACED" }},
			{"device substitution", func(_ *BridgeEvidence, _ *RoomEvidence, p *GhostPin) { p.Pin.Device = "FOREIGN" }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				b, r, p := bridge, room, saved
				tc.change(&b, &r, &p)
				bound, err := BindExact(context.Background(), want, b, r, p, resolveGhost, fresh)
				if !errors.Is(err, ErrRouteEvidence) || len(bound.deviceTrust.SignedDevice) != 0 {
					t.Fatal("accepted wrong scope", err)
				}
			})
		}
	}
	want, bridge, room, saved, fresh := candidateFixture(t, false)
	room.DMGhosts = append(room.DMGhosts, "@another:example.invalid")
	if _, err := BindExact(context.Background(), want, bridge, room, saved, resolveGhost, fresh); !errors.Is(err, ErrRouteEvidence) {
		t.Fatal("accepted ambiguous DM", err)
	}
}
