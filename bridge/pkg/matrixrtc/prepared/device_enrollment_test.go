//go:build cgo

package prepared

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

func openEnrollmentSQL(t *testing.T, path string, f *provisionFixture, first bool) DedicatedGoEnrollment {
	t.Helper()
	raw, e := sql.Open("sqlite3", path+"?_busy_timeout=5000&_synchronous=FULL")
	if e != nil {
		t.Fatal(e)
	}
	raw.SetMaxOpenConns(1)
	db, e := dbutil.NewWithDB(raw, "sqlite3")
	if e != nil {
		t.Fatal(e)
	}
	c := DedicatedGoEnrollment{
		DB: db, Owner: &sync.Mutex{}, AccountID: "provisioning-fixture-account", PickleKey: bytes.Repeat([]byte{0xd1}, 32), Lease: fixtureLease(true),
		User: f.pin.User, Device: f.pin.Device, FallbackDevice: "separate-existing-rust-device", ApprovedMaster: f.pin.Master,
	}
	if first {
		if e = c.store().DB.Upgrade(context.Background()); e != nil {
			t.Fatal(e)
		}
	}
	return c
}

func TestGoDeviceEnrollmentDurablyReservesIdentityBeforePublishingAndReopens(t *testing.T) {
	ctx := context.Background()
	f := recoveryProvisionFixture(t, false)
	f.deviceMissing, f.applyDevice, f.deviceUploadIsAmbiguous = true, true, true
	path := filepath.Join(t.TempDir(), "go-rtc.sqlite")
	c := openEnrollmentSQL(t, path, f, true)
	f.beforePublicUpload = func(raw json.RawMessage) {
		a, e := c.store().GetAccount(ctx)
		if e != nil || a == nil || a.Shared {
			t.Fatal("private account was not durably reserved before public upload")
		}
		s, k, e := a.Internal.IdentityKeys()
		if e != nil {
			t.Fatal(e)
		}
		var body struct {
			Keys map[string]string `json:"keys"`
		}
		if e = json.Unmarshal(raw, &body); e != nil || body.Keys["ed25519:"+c.Device] != s.String() || body.Keys["curve25519:"+c.Device] != k.String() {
			t.Fatal("keys sent don't match committed account")
		}
		ok, e := signatures.VerifySignatureJSON(raw, id.UserID(c.User), c.Device, s)
		if e != nil || !ok {
			t.Fatal("initial Go device proof was not self-signed")
		}
	}
	first, e := EnrollDedicatedGoDevice(ctx, f.auth, c, f.recovery)
	if e != nil || !first.Fresh.Proof.Confirmed || !first.Device.OwnerCrossSigned || first.Pin.Signing == f.pin.Signing ||
		f.publicUploads != 1 || f.uploads != 1 {
		t.Fatalf("new Go device wasn't independently confirmed after lost response: %v", e)
	}
	if e = c.DB.RawDB.Close(); e != nil {
		t.Fatal(e)
	}

	c = openEnrollmentSQL(t, path, f, false)
	defer c.DB.RawDB.Close()
	resumed, e := EnrollDedicatedGoDevice(ctx, f.auth, c, f.recovery)
	if e != nil || resumed.Pin != first.Pin || !resumed.Fresh.Same(first.Fresh) || f.publicUploads != 1 || f.uploads != 1 {
		t.Fatalf("reopen replaced own key or repeated uploads: %v", e)
	}
	changed := c
	changed.FallbackDevice = "different-fallback"
	if _, e = EnrollDedicatedGoDevice(ctx, f.auth, changed, f.recovery); !errors.Is(e, ErrDedicatedDevice) {
		t.Fatal("existing account reservation retargeted to another device")
	}
	f.deviceMissing = true
	if _, e = EnrollDedicatedGoDevice(ctx, f.auth, c, f.recovery); !errors.Is(e, ErrDedicatedDevice) || f.publicUploads != 1 {
		t.Fatal("revoked or unavailable device was silently recreated")
	}
}

func TestGoDeviceEnrollmentNeverAdoptsAnExistingUnownedOrFallbackDevice(t *testing.T) {
	ctx := context.Background()
	f := recoveryProvisionFixture(t, false)
	c := openEnrollmentSQL(t, filepath.Join(t.TempDir(), "go-rtc.sqlite"), f, true)
	defer c.DB.RawDB.Close()
	legacy := c
	legacy.FallbackDevice = c.Device
	if _, e := EnrollDedicatedGoDevice(ctx, f.auth, legacy, f.recovery); !errors.Is(e, ErrDedicatedDevice) || f.queries != 0 {
		t.Fatal("fallback device got past preflight")
	}
	if _, e := EnrollDedicatedGoDevice(ctx, f.auth, c, f.recovery); !errors.Is(e, ErrDedicatedDevice) || f.publicUploads != 0 || f.uploads != 0 {
		t.Fatal("an existing unowned device was overwritten or cross-signed")
	}
	account, e := c.store().GetAccount(ctx)
	if e != nil || account != nil {
		t.Fatal("a local identity was substituted for the remote existing account")
	}
}
