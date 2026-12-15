package prepared

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/backup"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

// InitialBackupDocument signs the already committed local backup public
// key using the same cross-signing master as the prepared ghost. This is
// data for a first-ever Matrix backup version only, never a reset.
func (d InitialKeyDraft) InitialBackupDocument(who focus.DeviceInboxIdentity, pin Pin) (mautrix.ReqRoomKeysVersionCreate[backup.MegolmAuthData], error) {
	var empty mautrix.ReqRoomKeysVersionCreate[backup.MegolmAuthData]
	enc := base64.RawStdEncoding
	master := enc.EncodeToString(pin.Master[:])
	if d.Validate(who) != nil || pin.User != who.User || pin.Device != who.Device || master != d.Public[initialKeyTypes[0]] {
		return empty, ErrInitialKeyDraft
	}
	key, e := d.Metadata.VerifyRecoveryKey(d.KeyID, d.Recovery)
	if key != nil {
		defer clear(key.Key)
	}
	if e != nil || key == nil {
		return empty, ErrInitialKeyDraft
	}
	doc := d.Secrets[initialKeyTypes[0]]
	seed, e := doc.Decrypt(initialKeyTypes[0], key)
	defer clear(seed)
	if e != nil || len(seed) != 32 {
		return empty, ErrInitialKeyDraft
	}
	signer := ed25519.NewKeyFromSeed(seed)
	defer clear(signer)
	data := map[string]string{"public_key": d.BackupPublic}
	raw, e := canonicaljson.Marshal(data)
	if e != nil {
		return empty, e
	}
	proof := enc.EncodeToString(ed25519.Sign(signer, raw))
	return mautrix.ReqRoomKeysVersionCreate[backup.MegolmAuthData]{
		Algorithm: id.KeyBackupAlgorithmMegolmBackupV1,
		AuthData: backup.MegolmAuthData{PublicKey: id.Ed25519(d.BackupPublic),
			Signatures: signatures.NewSingleSignature(id.UserID(who.User), id.KeyAlgorithmEd25519, master, proof)},
	}, nil
}

// MatchInitialBackupVersion recognizes the exact expected key and root
// signature in a fresh current-version response. Unsupported or existing
// different backups must be left unchanged.
func (d InitialKeyDraft) MatchInitialBackupVersion(who focus.DeviceInboxIdentity, pin Pin, raw []byte) (id.KeyBackupVersion, error) {
	enc := base64.RawStdEncoding
	master := enc.EncodeToString(pin.Master[:])
	if d.Validate(who) != nil || pin.User != who.User || pin.Device != who.Device ||
		d.Public[initialKeyTypes[0]] != master || len(raw) > 32<<10 {
		return "", ErrInitialKeyDraft
	}
	var reply struct {
		Algorithm id.KeyBackupAlgorithm `json:"algorithm"`
		AuthData  json.RawMessage       `json:"auth_data"`
		Version   string                `json:"version"`
	}
	var info backup.MegolmAuthData
	if strictjson.Decode(raw, &reply, false) != nil || reply.Algorithm != id.KeyBackupAlgorithmMegolmBackupV1 ||
		reply.Version == "" || len(reply.Version) > 64 || strictjson.Decode(reply.AuthData, &info, true) != nil ||
		info.PublicKey.String() != d.BackupPublic {
		return "", ErrInitialKeyDraft
	}
	if ok, e := signatures.VerifySignatureJSON(reply.AuthData, id.UserID(who.User), master, id.Ed25519(master)); e != nil || !ok {
		return "", ErrInitialKeyDraft
	}
	return id.KeyBackupVersion(reply.Version), nil
}
