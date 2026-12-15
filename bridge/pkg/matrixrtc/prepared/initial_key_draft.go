package prepared

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix/crypto/backup"
	"maunium.net/go/mautrix/crypto/ssss"
	"maunium.net/go/mautrix/event"
)

var ErrInitialKeyDraft = errors.New("initial ghost key draft is invalid or bound to a different device")

// InitialKeyDraft is a local-only bootstrap record. It must be written to an
// exclusive, durable private file before any server mutations. Recovery is
// sensitive; no draft, seed or recovery credential is safe to log. The
// encrypted payload bytes are created once, never re-encrypted on retries.
type InitialKeyDraft struct {
	Version      int                                              `json:"version"`
	Home         string                                           `json:"homeserver"`
	User         string                                           `json:"user_id"`
	Device       string                                           `json:"device_id"`
	Recovery     string                                           `json:"recovery_key"`
	KeyID        string                                           `json:"key_id"`
	Metadata     ssss.KeyMetadata                                 `json:"key_metadata"`
	Public       map[string]string                                `json:"public_keys"`
	Secrets      map[string]ssss.EncryptedAccountDataEventContent `json:"encrypted_secrets"`
	BackupPublic string                                           `json:"backup_public_key"`
	BackupSecret ssss.EncryptedAccountDataEventContent            `json:"encrypted_backup_secret"`
}

func (InitialKeyDraft) String() string     { return "initial ghost key draft (redacted)" }
func (d InitialKeyDraft) GoString() string { return d.String() }

// Format also protects pointers and direct %+v/%s/%q formatters.
func (d InitialKeyDraft) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(d.String())) }

var initialKeyTypes = [...]string{
	event.AccountDataCrossSigningMaster.Type,
	event.AccountDataCrossSigningSelf.Type,
	event.AccountDataCrossSigningUser.Type,
}

// PrepareInitialKeyDraft checks an exact, authenticated fresh device and
// generates Matrix-standard SSSS and three independent signing keys locally.
// It uploads nothing. No restart path may call this in place of an existing
// draft, and this observation does not grant future permission to write.
func PrepareInitialKeyDraft(ctx context.Context, lane *focus.DeviceProvisioning) (InitialKeyDraft, error) {
	if lane == nil || lane.CheckInitialKeyState(ctx) != nil {
		return InitialKeyDraft{}, ErrInitialKeyDraft
	}
	return newInitialKeyDraft(lane.Identity())
}

func newInitialKeyDraft(who focus.DeviceInboxIdentity) (InitialKeyDraft, error) {
	if who.Homeserver == "" || !strings.HasPrefix(who.User, "@") || !strings.Contains(who.User, ":") || who.Device == "" {
		return InitialKeyDraft{}, ErrInitialKeyDraft
	}
	key, err := ssss.NewKey("")
	if err != nil {
		return InitialKeyDraft{}, ErrInitialKeyDraft
	}
	defer clear(key.Key)
	d := InitialKeyDraft{
		Version: 2, Home: who.Homeserver, User: who.User, Device: who.Device,
		Recovery: key.RecoveryKey(), KeyID: key.ID, Metadata: *key.Metadata,
		Public: make(map[string]string, 3), Secrets: make(map[string]ssss.EncryptedAccountDataEventContent, 3),
	}
	for _, kind := range initialKeyTypes {
		public, private, err := ed25519.GenerateKey(nil)
		if err != nil {
			return InitialKeyDraft{}, ErrInitialKeyDraft
		}
		seed := private.Seed()
		clear(private)
		d.Public[kind] = base64.RawStdEncoding.EncodeToString(public)
		d.Secrets[kind] = ssss.EncryptedAccountDataEventContent{Encrypted: map[string]ssss.EncryptedKeyData{key.ID: key.Encrypt(kind, seed)}}
		clear(seed)
	}
	backupKey, err := backup.NewMegolmBackupKey()
	if err != nil {
		return InitialKeyDraft{}, ErrInitialKeyDraft
	}
	bytes := backupKey.Bytes()
	defer clear(bytes)
	d.BackupPublic = base64.RawStdEncoding.EncodeToString(backupKey.PublicKey().Bytes())
	d.BackupSecret = ssss.EncryptedAccountDataEventContent{Encrypted: map[string]ssss.EncryptedKeyData{key.ID: key.Encrypt(event.AccountDataMegolmBackupKey.Type, bytes)}}
	if d.Validate(who) != nil {
		return InitialKeyDraft{}, ErrInitialKeyDraft
	}
	return d, nil
}

// Validate re-authenticates the saved encryption metadata and decrypts all
// three independently scoped Matrix documents to verify their advertised
// public keys. It cannot treat a modified seed or ciphertext as a new draft.
func (d InitialKeyDraft) Validate(who focus.DeviceInboxIdentity) error {
	if d.Version != 2 || d.Home == "" || d.User == "" || d.Device == "" ||
		d.Home != who.Homeserver || d.User != who.User || d.Device != who.Device ||
		len(d.Recovery) > 128 || len(d.KeyID) != base64.RawStdEncoding.EncodedLen(24) ||
		!decodeExistingSecret(d.KeyID, 24) || d.Metadata.Algorithm != ssss.AlgorithmAESHMACSHA2 ||
		d.Metadata.Passphrase != nil || !decodeExistingSecret(d.Metadata.IV, 16) ||
		!decodeExistingSecret(d.Metadata.MAC, 32) || len(d.Public) != len(initialKeyTypes) ||
		len(d.Secrets) != len(initialKeyTypes) {
		return ErrInitialKeyDraft
	}
	key, err := d.Metadata.VerifyRecoveryKey(d.KeyID, d.Recovery)
	if key != nil {
		defer clear(key.Key)
	}
	if err != nil || key == nil || len(key.Key) != 32 {
		return ErrInitialKeyDraft
	}
	publicSeen := make(map[string]bool, len(initialKeyTypes))
	for _, kind := range initialKeyTypes {
		pub := d.Public[kind]
		if !decodeExistingSecret(pub, ed25519.PublicKeySize) || publicSeen[pub] {
			return ErrInitialKeyDraft
		}
		publicSeen[pub] = true
		doc := d.Secrets[kind]
		rec, ok := doc.Encrypted[d.KeyID]
		if !ok || len(doc.Encrypted) != 1 || len(doc.Metadata) != 0 ||
			!decodeExistingSecret(rec.IV, 16) || !decodeExistingSecret(rec.MAC, 32) ||
			!decodeExistingSecret(rec.Ciphertext, base64.RawStdEncoding.EncodedLen(ed25519.SeedSize)) {
			return ErrInitialKeyDraft
		}
		seed, err := doc.Decrypt(kind, key)
		if err != nil || len(seed) != ed25519.SeedSize {
			clear(seed)
			return ErrInitialKeyDraft
		}
		signer := ed25519.NewKeyFromSeed(seed)
		clear(seed)
		calculated := base64.RawStdEncoding.EncodeToString(signer.Public().(ed25519.PublicKey))
		clear(signer)
		if calculated != pub {
			return ErrInitialKeyDraft
		}
	}
	if !decodeExistingSecret(d.BackupPublic, 32) || publicSeen[d.BackupPublic] {
		return ErrInitialKeyDraft
	}
	box, ok := d.BackupSecret.Encrypted[d.KeyID]
	if !ok || len(d.BackupSecret.Encrypted) != 1 || len(d.BackupSecret.Metadata) != 0 ||
		!decodeExistingSecret(box.IV, 16) || !decodeExistingSecret(box.MAC, 32) ||
		!decodeExistingSecret(box.Ciphertext, base64.RawStdEncoding.EncodedLen(32)) {
		return ErrInitialKeyDraft
	}
	secret, err := d.BackupSecret.Decrypt(event.AccountDataMegolmBackupKey.Type, key)
	defer clear(secret)
	if err != nil || len(secret) != 32 {
		return ErrInitialKeyDraft
	}
	recovered, err := backup.MegolmBackupKeyFromBytes(secret)
	if err != nil || base64.RawStdEncoding.EncodeToString(recovered.PublicKey().Bytes()) != d.BackupPublic {
		return ErrInitialKeyDraft
	}
	return nil
}
