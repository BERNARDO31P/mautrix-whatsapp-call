package trust

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"testing"
)

func TestOwnerSignedDevicesMatchesOnlyThePreviouslyPinnedCallerMaster(t *testing.T) {
	f := testFixture(t)
	got, err := OwnerSignedDevices(enc(t, f.response), user, f.validated.MasterKey, 8)
	if err != nil || len(got) != 1 || got[0].Device != device || !got[0].OwnerCrossSigned || got[0].DirectlyVerified {
		t.Fatalf("existing owner-signed device not retained: %v", err)
	}

	const second = "SECOND"
	dev := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{9}, ed25519.SeedSize))
	newDevice := map[string]any{"user_id": user, "device_id": second, "keys": map[string]any{
		"ed25519:" + second: pub(dev), "curve25519:" + second: base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32)),
	}}
	signWith(t, newDevice, second, dev)
	set := f.response["device_keys"].(map[string]any)[user].(map[string]any)
	set[second] = newDevice

	got, err = OwnerSignedDevices(enc(t, f.response), user, f.validated.MasterKey, 8)
	if err != nil || len(got) != 1 {
		t.Fatal("a self-signed device without an owner signature was accepted", err)
	}
	signWith(t, newDevice, pub(f.self), f.self)
	got, err = OwnerSignedDevices(enc(t, f.response), user, f.validated.MasterKey, 8)
	if err != nil || len(got) != 2 || got[1].Device != second {
		t.Fatal("new device with a valid owner signature did not validate", err)
	}
	if _, err = OwnerSignedDevices(enc(t, f.response), user, f.validated.MasterKey, 1); !errors.Is(err, ErrUntrusted) {
		t.Fatal("an over-limit audience was silently truncated")
	}
	otherMaster := pub(ed25519.NewKeyFromSeed(bytes.Repeat([]byte{8}, ed25519.SeedSize)))
	if _, err = OwnerSignedDevices(enc(t, f.response), user, otherMaster, 8); !errors.Is(err, ErrUntrusted) {
		t.Fatal("wrong master accepted")
	}
	if _, err = OwnerSignedDevices(enc(t, f.response), "@other:example.invalid", f.validated.MasterKey, 8); !errors.Is(err, ErrUntrusted) {
		t.Fatal("wrong Matrix account accepted")
	}
}
