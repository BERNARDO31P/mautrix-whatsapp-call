package prepared

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/id"
)

var ErrDedicatedDevice = errors.New("Go MatrixRTC device has no safely reusable enrollment")

// DedicatedGoEnrollment uses an already-created replacement Matrix login
// and an independent approved master key. The replacement login must be
// exclusively reserved for this owner; Matrix public device-key upload
// has no compare-and-set API. Never point this at Rust state.
type DedicatedGoEnrollment struct {
	DB                           *dbutil.Database
	Owner                        *sync.Mutex
	AccountID                    string
	PickleKey                    []byte
	Lease                        Lease
	User, Device, FallbackDevice string
	ApprovedMaster               [32]byte
	InitialOnly                  bool
}

type GoEnrollmentProof struct {
	Pin    Pin
	Device trust.ValidatedDevice
	Fresh  trust.Result
	// One-time-key replenishment and durable operational readiness are
	// deliberately separate from this public-key/cross-signing transaction.
}

func (c DedicatedGoEnrollment) store() *crypto.SQLCryptoStore {
	return crypto.NewSQLCryptoStore(c.DB, nil, c.AccountID, id.DeviceID(c.Device), c.PickleKey)
}

func (c DedicatedGoEnrollment) active(ctx context.Context) bool {
	return ctx.Err() == nil && c.Lease.Live()
}

func (c DedicatedGoEnrollment) valid(ctx context.Context) bool {
	return c.commonValid(ctx) && ((c.InitialOnly && c.FallbackDevice == "") ||
		(!c.InitialOnly && c.FallbackDevice != "" && c.Device != c.FallbackDevice))
}

func (c DedicatedGoEnrollment) commonValid(ctx context.Context) bool {
	if ctx == nil || ctx.Err() != nil || c.DB == nil || c.Owner == nil || c.Lease == nil || !c.Lease.Live() ||
		c.AccountID == "" || len(c.AccountID) > 512 || len(c.PickleKey) < 32 || len(c.PickleKey) > 64 ||
		c.User == "" || c.Device == "" || c.ApprovedMaster == ([32]byte{}) {
		return false
	}
	_, nested := c.DB.Execable(ctx).(dbutil.Transaction)
	return !nested
}

func (c DedicatedGoEnrollment) prepareAccount(ctx context.Context, lane focus.DeviceInboxIdentity, remotePresent bool) (Pin, []byte, error) {
	var pin Pin
	var document []byte
	enc := base64.RawStdEncoding
	master := enc.EncodeToString(c.ApprovedMaster[:])
	e := c.DB.DoTxn(ctx, nil, func(tx context.Context) error {
		if !c.active(tx) {
			return ErrDedicatedDevice
		}
		if _, e := c.DB.Exec(tx, `CREATE TABLE IF NOT EXISTS matrixrtc_go_enrollment (
			account_id TEXT PRIMARY KEY, homeserver TEXT NOT NULL, user_id TEXT NOT NULL,
			device_id TEXT NOT NULL, fallback_device TEXT NOT NULL, approved_master TEXT NOT NULL
		)`); e != nil {
			return ErrDedicatedDevice
		}
		var home, user, device, fallback, root string
		qe := c.DB.QueryRow(tx, `SELECT homeserver,user_id,device_id,fallback_device,approved_master
			FROM matrixrtc_go_enrollment WHERE account_id=$1`, c.AccountID).Scan(&home, &user, &device, &fallback, &root)
		store := c.store()
		savedID, e := store.FindDeviceID(tx)
		if e != nil {
			return ErrDedicatedDevice
		}
		account, e := store.GetAccount(tx)
		if e != nil {
			return ErrDedicatedDevice
		}
		switch {
		case errors.Is(qe, sql.ErrNoRows):
			if account != nil || savedID != "" || remotePresent {
				return ErrDedicatedDevice
			}
			account = crypto.NewOlmAccount()
			// Both writes precede any remote upload, and no regeneration is
			// permitted if a persisted key or prior enrollment already exists.
			if e = store.PutAccount(tx, account); e != nil {
				return ErrDedicatedDevice
			}
			if _, e = c.DB.Exec(tx, `INSERT INTO matrixrtc_go_enrollment
				(account_id,homeserver,user_id,device_id,fallback_device,approved_master)
				VALUES ($1,$2,$3,$4,$5,$6)`, c.AccountID, lane.Homeserver, c.User, c.Device, c.FallbackDevice, master); e != nil {
				return ErrDedicatedDevice
			}
		case qe != nil || account == nil || savedID != id.DeviceID(c.Device) || home != lane.Homeserver || user != c.User ||
			device != c.Device || fallback != c.FallbackDevice || root != master:
			return ErrDedicatedDevice
		case account.Shared && !remotePresent:
			// Server disappearance of this previously enrolled device is a
			// revocation or outage, not permission to recreate it.
			return ErrDedicatedDevice
		}
		sign, curve, e := account.Internal.IdentityKeys()
		if e != nil {
			return ErrDedicatedDevice
		}
		a, e := enc.Strict().DecodeString(sign.String())
		if e != nil || len(a) != 32 {
			return ErrDedicatedDevice
		}
		b, e := enc.Strict().DecodeString(curve.String())
		if e != nil || len(b) != 32 {
			return ErrDedicatedDevice
		}
		pin = Pin{User: c.User, Device: c.Device, Signing: [32]byte(a), Identity: [32]byte(b), Master: c.ApprovedMaster}
		d := map[string]any{
			"user_id": c.User, "device_id": c.Device, "algorithms": []id.Algorithm{id.AlgorithmMegolmV1, id.AlgorithmOlmV1},
			"keys": map[string]string{"ed25519:" + c.Device: sign.String(), "curve25519:" + c.Device: curve.String()},
		}
		sig, e := account.SignJSON(d)
		if e != nil {
			return ErrDedicatedDevice
		}
		d["signatures"] = map[string]map[string]string{c.User: {"ed25519:" + c.Device: sig}}
		document, e = json.Marshal(d)
		if e != nil || !c.active(tx) {
			return ErrDedicatedDevice
		}
		return nil
	})
	if e != nil {
		return Pin{}, nil, errors.Join(ErrDedicatedDevice, e)
	}
	return pin, document, nil
}

func (c DedicatedGoEnrollment) markPublicKeys(ctx context.Context, pin Pin) error {
	return c.DB.DoTxn(ctx, nil, func(tx context.Context) error {
		if !c.active(tx) {
			return ErrDedicatedDevice
		}
		store := c.store()
		dev, e := store.FindDeviceID(tx)
		if e != nil || string(dev) != pin.Device {
			return ErrDedicatedDevice
		}
		account, e := store.GetAccount(tx)
		if e != nil || account == nil {
			return ErrDedicatedDevice
		}
		rs, rc, e := account.Internal.IdentityKeys()
		if e != nil || !wireKey(rs.String(), pin.Signing) || !wireKey(rc.String(), pin.Identity) {
			return ErrDedicatedDevice
		}
		if account.Shared {
			return nil
		}
		account.Shared = true
		if store.PutAccount(tx, account) != nil || !c.active(tx) {
			return ErrDedicatedDevice
		}
		return nil
	})
}

// EnrollDedicatedGoDevice creates or recovers the Go-only Olm account behind
// an already-issued dedicated login. The existing pinned root and recovery
// credential are mandatory. A homeserver write is never retried blindly.
// This does not switch variants or create/read Rust credentials.
func EnrollDedicatedGoDevice(ctx context.Context, auth *focus.Authorization, c DedicatedGoEnrollment, recovery RecoveryCredential) (GoEnrollmentProof, error) {
	var result GoEnrollmentProof
	if auth == nil || !c.valid(ctx) || c.InitialOnly {
		return result, ErrDedicatedDevice
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	c.Owner.Lock()
	defer c.Owner.Unlock()
	active := func() bool { return c.active(ctx) }
	lane, e := auth.OpenDeviceProvisioning(ctx, c.User, c.Device, active)
	if e != nil {
		return result, e
	}
	initial, e := lane.OwnKeys(ctx)
	if e != nil {
		return result, e
	}
	authority, e := trust.InspectEnrollmentAuthority(c.User, c.Device, c.ApprovedMaster, initial)
	if e != nil {
		return result, e
	}
	key, metadata, secret, e := lane.RecoveryDocuments(ctx)
	if e != nil {
		return result, errors.Join(ErrExistingRecovery, e)
	}
	seed, e := recoverSelfSigning(key, metadata, secret, recovery)
	if e != nil {
		return result, e
	}
	defer clear(seed)
	signer := ed25519.NewKeyFromSeed(seed)
	defer clear(signer)
	if base64.RawStdEncoding.EncodeToString(signer.Public().(ed25519.PublicKey)) != authority.SelfSigner || !active() {
		return result, ErrExistingRecovery
	}
	pin, doc, e := c.prepareAccount(ctx, lane.Identity(), authority.DevicePresent)
	if e != nil {
		return result, e
	}
	var sharedErr error
	seen := initial
	if !authority.DevicePresent {
		// Recheck only after the new private key and binding are durable.
		// The dedicated new login must still have no competing key uploader.
		seen, e = lane.OwnKeys(ctx)
		if e != nil {
			return result, e
		}
		now, e := trust.InspectEnrollmentAuthority(c.User, c.Device, c.ApprovedMaster, seen)
		if e != nil || now.SelfSigner != authority.SelfSigner {
			return result, errors.Join(ErrDedicatedDevice, e)
		}
		if !now.DevicePresent {
			sharedErr = lane.UploadNewDevicePublicKeys(ctx, doc)
			seen, e = lane.OwnKeys(ctx)
			if e != nil {
				return result, errors.Join(ErrDedicatedDevice, sharedErr, e)
			}
		}
	}
	proof, e := trust.InspectEnrollmentDevice(trust.EnrollmentOwner{User: c.User, Device: c.Device, Signing: pin.Signing, Identity: pin.Identity, Master: pin.Master}, seen)
	if e != nil || proof.SelfSigner() != authority.SelfSigner || !active() {
		return result, errors.Join(ErrDedicatedDevice, sharedErr, e)
	}
	req, e := proof.SignatureRequest(seed)
	if e != nil {
		return result, errors.Join(ErrExistingRecovery, e)
	}
	if e = c.markPublicKeys(ctx, pin); e != nil {
		return result, e
	}
	var signErr error
	if !proof.AlreadySigned() {
		signErr = lane.UploadOwnDeviceSignature(ctx, proof.SelfSigner(), req)
		seen, e = lane.OwnKeys(ctx)
		if e != nil {
			return result, errors.Join(ErrDedicatedDevice, signErr, e)
		}
	}
	saved, verified, e := proof.Confirm(seen)
	if e != nil || !active() {
		return result, errors.Join(ErrDedicatedDevice, signErr, e)
	}
	return GoEnrollmentProof{Pin: pin, Device: saved, Fresh: verified}, nil
}
