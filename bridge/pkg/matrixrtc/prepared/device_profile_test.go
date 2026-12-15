//go:build cgo && goolm

package prepared

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
)

func TestGoDeviceProfileReopensVerifiedWithoutMutatingLoginKeysOrRecovery(t *testing.T) {
	ctx := context.Background()
	f := recoveryProvisionFixture(t, false)
	f.deviceMissing, f.applyDevice, f.applyOTKs = true, true, true
	path := filepath.Join(t.TempDir(), "rtc-go.sqlite")
	cfg := openEnrollmentSQL(t, path, f, true)
	if p, e := OpenDeviceProfile(ctx, f.auth, cfg); !errors.Is(e, ErrGoDeviceProfile) || p != nil ||
		f.queries != 0 || f.publicUploads != 0 || len(f.otkUploads) != 0 {
		t.Fatal("runtime attempted to provision a missing profile")
	}
	prepared, e := PrepareDeviceProfile(ctx, f.auth, cfg, f.recovery, 5)
	if e != nil || prepared == nil || !prepared.Live() || f.publicUploads != 1 || f.uploads != 1 || len(f.otkUploads) != 1 {
		t.Fatalf("dedicated device profile did not become ready: %v", e)
	}
	pin := prepared.Pin()
	prepared.Close()
	if prepared.Live() {
		t.Fatal("closed profile remained live")
	}
	if e = cfg.DB.RawDB.Close(); e != nil {
		t.Fatal(e)
	}
	cfg = openEnrollmentSQL(t, path, f, false)
	defer cfg.DB.RawDB.Close()
	beforeOTK := len(f.otkUploads)
	beforeSS := f.ssReads
	p, e := OpenDeviceProfile(ctx, f.auth, cfg)
	if e != nil || p.Pin() != pin || len(f.otkUploads) != beforeOTK || f.ssReads != beforeSS ||
		f.publicUploads != 1 || f.uploads != 1 {
		t.Fatalf("runtime republished or replaced credentials while reopening: %v", e)
	}
	defer p.Close()
	state := mautrix.NewMemoryStateStore().(crypto.StateStore)
	loaded := 0
	for i := 0; i < 2; i++ {
		e = p.WithOlm(ctx, state, func(_ context.Context, m *crypto.OlmMachine) error {
			if !sameAccount(m.GetAccount(), pin) || string(m.Client.DeviceID) != cfg.Device {
				t.Fatal("Go RTC machine loaded the wrong account or device")
			}
			loaded++
			return nil
		})
		if e != nil {
			t.Fatal(e)
		}
	}
	f.wrongDevice = true
	if e = p.WithOlm(ctx, state, func(context.Context, *crypto.OlmMachine) error {
		loaded++
		return nil
	}); !errors.Is(e, ErrGoDeviceProfile) || loaded != 2 {
		t.Fatal("a changed server device was allowed to use local Olm keys")
	}
}

func TestGoProfileDoesNotPublishReadinessAfterAmbiguousOneTimeKeys(t *testing.T) {
	ctx := context.Background()
	f := recoveryProvisionFixture(t, false)
	f.deviceMissing, f.applyDevice, f.otkUploadAmbiguous = true, true, true
	cfg := openEnrollmentSQL(t, filepath.Join(t.TempDir(), "rtc-go.sqlite"), f, true)
	defer cfg.DB.RawDB.Close()
	p, e := PrepareDeviceProfile(ctx, f.auth, cfg, f.recovery, 5)
	if p != nil || !errors.Is(e, ErrGoDeviceProfile) || !errors.Is(e, ErrOneTimeKeys) {
		t.Fatal("an unconfirmed OTK upload created a ready device")
	}
	if p, e = OpenDeviceProfile(ctx, f.auth, cfg); p != nil || !errors.Is(e, ErrGoDeviceProfile) {
		t.Fatal("runtime reinterpreted a partial enrollment as ready")
	}
}
