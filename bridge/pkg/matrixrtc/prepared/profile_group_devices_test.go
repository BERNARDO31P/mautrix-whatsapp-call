//go:build cgo && goolm

package prepared

import (
	"context"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"maunium.net/go/mautrix/id"
)

func TestGroupDeviceImportRollsBackEntireBatchOnPinnedDeviceConflict(t *testing.T) {
	_, p, _ := testedDeviceProfile(t)
	ctx := context.Background()
	live := func() bool { return true }
	good := admission.DeviceProof{User: "@first:example.invalid", Device: "FIRST", Confirmed: true, SigningKey: [32]byte{7}, IdentityKey: [32]byte{8}}
	prior := admission.DeviceProof{User: "@other:example.invalid", Device: "OTHER", Confirmed: true, SigningKey: [32]byte{9}, IdentityKey: [32]byte{10}}
	if e := p.storeRemoteGroup(ctx, []admission.DeviceProof{prior}, live); e != nil {
		t.Fatal(e)
	}
	changed := prior
	changed.IdentityKey[0]++
	if e := p.storeRemoteGroup(ctx, []admission.DeviceProof{good, changed}, live); e == nil {
		t.Fatal("changed accepted identity was imported")
	}
	if d, e := p.cfg.store().GetDevice(ctx, id.UserID(good.User), id.DeviceID(good.Device)); e != nil || d != nil {
		t.Fatal("a failed batch silently committed its first device:", e)
	}
	if e := p.storeRemoteGroup(ctx, []admission.DeviceProof{good, prior}, live); e != nil {
		t.Fatal(e)
	}
	if d, e := p.cfg.store().GetDevice(ctx, id.UserID(good.User), id.DeviceID(good.Device)); e != nil || d == nil || d.Deleted {
		t.Fatal("valid exact batch was not committed:", e)
	}
}
