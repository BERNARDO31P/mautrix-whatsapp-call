package prepared

import (
	"context"
	"encoding/base64"
	"encoding/json"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/crypto/backup"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// ImportExistingBackupAuthority checks an existing backup without changing
// it. For a migration the original SSSS recovery credential, not a newly
// generated Go key or untrusted public response, establishes this authority.
// The retained authority has no private seed and allows one exact version.
func ImportExistingBackupAuthority(who focus.DeviceInboxIdentity, pin Pin, keyID string, metadata, secret []byte,
	credential RecoveryCredential, latest []byte) (RoomBackupAuthority, error) {
	var none RoomBackupAuthority
	if who.User == "" || who.Device == "" || pin.User != who.User || pin.Device != who.Device ||
		pin.Master == ([32]byte{}) || len(latest) > 32<<10 {
		return none, ErrRoomBackupScope
	}
	var response struct {
		Algorithm id.KeyBackupAlgorithm `json:"algorithm"`
		Auth      json.RawMessage       `json:"auth_data"`
		Version   id.KeyBackupVersion   `json:"version"`
	}
	if strictjson.Decode(latest, &response, false) != nil {
		return none, ErrRoomBackupScope
	}
	seed, e := recoverScopedSecret(event.AccountDataMegolmBackupKey.Type, keyID, metadata, secret, credential)
	defer clear(seed)
	if e != nil || len(seed) != 32 {
		return none, ErrRoomBackupScope
	}
	priv, e := backup.MegolmBackupKeyFromBytes(seed)
	if e != nil {
		return none, ErrRoomBackupScope
	}
	public := base64.RawStdEncoding.EncodeToString(priv.PublicKey().Bytes())
	authority, e := (RoomBackupAuthority{owner: pin, public: public, verifiedExistingPrivate: true}).WithPinnedVersion(response.Version)
	if e != nil {
		return none, e
	}
	if _, e = authority.Observe(who, pin, latest); e != nil {
		return none, e
	}
	return authority, nil
}

// VerifyExistingBackupRecovery obtains the verified migrated ghost's
// current backup version and only its own encrypted recovery secret. A
// definitive absence is a non-error, never permission to create a backup.
// It neither updates server recovery nor returns private material.
func (p *GoDeviceProfile) VerifyExistingBackupRecovery(ctx context.Context, credential RecoveryCredential) (RoomBackupAuthority, bool, error) {
	var none RoomBackupAuthority
	if p == nil || !p.Live() || ctx == nil || ctx.Err() != nil || p.cfg.InitialOnly {
		return none, false, ErrRoomBackupScope
	}
	active := func() bool { return p.Live() && ctx.Err() == nil }
	lane, e := p.auth.OpenDeviceProvisioning(ctx, p.pin.User, p.pin.Device, active)
	if e != nil {
		return none, false, e
	}
	keys, e := lane.OwnKeys(ctx)
	defer clear(keys)
	if e != nil {
		return none, false, e
	}
	verified, e := trust.Check(p.stored, keys)
	if e != nil || !verified.Proof.Confirmed || verified.Proof.SigningKey != p.pin.Signing || verified.Proof.IdentityKey != p.pin.Identity {
		return none, false, ErrRoomBackupScope
	}
	latest, missing, e := lane.ReadInitialBackupVersion(ctx)
	defer clear(latest)
	if e != nil {
		return none, false, e
	}
	if missing {
		return none, false, nil
	}
	keyID, metadata, reserved, e := lane.RecoveryDocuments(ctx)
	defer clear(metadata)
	clear(reserved)
	if e != nil {
		return none, false, e
	}
	box, missing, e := lane.ReadInitialRecoveryDocument(ctx, focus.InitialBackupSecret, "")
	defer clear(box)
	if e != nil || missing || !active() {
		return none, false, ErrRoomBackupScope
	}
	authority, e := ImportExistingBackupAuthority(lane.Identity(), p.pin, keyID, metadata, box, credential, latest)
	if e != nil || !active() {
		return none, false, ErrRoomBackupScope
	}
	return authority, true, nil
}

// RecoveredRoomBackupBinding contains only the public result of comparing
// an existing backup to its original recovery secret. Callers may persist
// it in the owner-only Go device store, but not substitute a server response
// for this local record.
type RecoveredRoomBackupBinding struct {
	Home      string              `json:"homeserver"`
	Owner     Pin                 `json:"owner"`
	Version   id.KeyBackupVersion `json:"version"`
	PublicKey string              `json:"public_key"`
}

func (a RoomBackupAuthority) RecoveredBinding(who focus.DeviceInboxIdentity) (RecoveredRoomBackupBinding, error) {
	if !a.verifiedExistingPrivate || a.version == "" || a.public == "" || who.Homeserver == "" ||
		a.owner.User != who.User || a.owner.Device != who.Device {
		return RecoveredRoomBackupBinding{}, ErrRoomBackupScope
	}
	return RecoveredRoomBackupBinding{Home: who.Homeserver, Owner: a.owner, Version: a.version, PublicKey: a.public}, nil
}

// OpenRecoveredRoomBackup verifies the persisted public proof against the
// exact device and an independently fresh read of the same backup version.
func OpenRecoveredRoomBackup(binding RecoveredRoomBackupBinding, who focus.DeviceInboxIdentity, pin Pin, latest []byte) (RoomBackupAuthority, error) {
	var none RoomBackupAuthority
	if binding.Home != who.Homeserver || binding.Owner != pin || pin.User != who.User || pin.Device != who.Device ||
		pin.Master == ([32]byte{}) || !decodeExistingSecret(binding.PublicKey, 32) {
		return none, ErrRoomBackupScope
	}
	a, e := (RoomBackupAuthority{owner: pin, public: binding.PublicKey, verifiedExistingPrivate: true}).WithPinnedVersion(binding.Version)
	if e != nil {
		return none, e
	}
	if _, e = a.Observe(who, pin, latest); e != nil {
		return none, e
	}
	return a, nil
}
