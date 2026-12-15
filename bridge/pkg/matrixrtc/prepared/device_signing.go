package prepared

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/ssss"
	"maunium.net/go/mautrix/event"
)

var ErrExistingRecovery = errors.New("existing MatrixRTC recovery could not be verified; leave it unchanged")

type RecoveryKind uint8

const (
	RecoveryPassphrase RecoveryKind = iota + 1
	RecoveryKey
	RecoveryExistingCredential
)

// RecoveryCredential is only used while opening existing recovery. Keep it
// out of logs, command arguments, readiness records and the device database.
type RecoveryCredential struct {
	Kind   RecoveryKind
	Secret string
}

func (RecoveryCredential) String() string   { return "Matrix RTC recovery credential (redacted)" }
func (RecoveryCredential) GoString() string { return "Matrix RTC recovery credential (redacted)" }

func decodeExistingSecret(s string, size int) bool {
	p, e := base64.RawStdEncoding.Strict().DecodeString(strings.TrimRight(s, "="))
	defer clear(p)
	return e == nil && len(p) == size &&
		(s == base64.RawStdEncoding.EncodeToString(p) || s == base64.StdEncoding.EncodeToString(p))
}

func recoverSelfSigning(id string, rawMetadata, rawSecret []byte, c RecoveryCredential) ([]byte, error) {
	return recoverScopedSecret(event.AccountDataCrossSigningSelf.Type, id, rawMetadata, rawSecret, c)
}

func recoverScopedSecret(kind, id string, rawMetadata, rawSecret []byte, c RecoveryCredential) ([]byte, error) {
	if kind != event.AccountDataCrossSigningSelf.Type && kind != event.AccountDataMegolmBackupKey.Type {
		return nil, ErrExistingRecovery
	}
	if c.Secret == "" || len(c.Secret) > 4096 || id == "" || len(id) > 128 || len(rawMetadata) > 16<<10 || len(rawSecret) > 16<<10 {
		return nil, ErrExistingRecovery
	}
	var meta ssss.KeyMetadata
	if strictjson.Decode(rawMetadata, &meta, false) != nil || meta.Algorithm != ssss.AlgorithmAESHMACSHA2 ||
		!decodeExistingSecret(meta.IV, 16) || !decodeExistingSecret(meta.MAC, 32) {
		return nil, ErrExistingRecovery
	}
	var k *ssss.Key
	var err error
	verifyPassphrase := func() (*ssss.Key, error) {
		pass := meta.Passphrase
		if pass == nil || pass.Algorithm != ssss.PassphraseAlgorithmPBKDF2 || pass.Iterations < 100000 ||
			pass.Iterations > 2000000 || pass.Bits != 0 && pass.Bits != 256 || len(pass.Salt) < 8 || len(pass.Salt) > 512 {
			return nil, ErrExistingRecovery
		}
		return meta.VerifyPassphrase(id, c.Secret)
	}
	switch c.Kind {
	case RecoveryPassphrase:
		k, err = verifyPassphrase()
	case RecoveryKey:
		k, err = meta.VerifyRecoveryKey(id, c.Secret)
	case RecoveryExistingCredential:
		// The native recovery file can contain an encoded key or its
		// generated passphrase. Both paths authenticate the current
		// secret-storage metadata; neither rewrites/reset recovery.
		k, err = meta.VerifyRecoveryKey(id, c.Secret)
		if err != nil || k == nil {
			if k != nil {
				clear(k.Key)
			}
			k, err = verifyPassphrase()
		}
	default:
		return nil, ErrExistingRecovery
	}
	if k != nil {
		defer clear(k.Key)
	}
	if err != nil || k == nil || len(k.Key) != 32 {
		return nil, ErrExistingRecovery
	}
	var secret ssss.EncryptedAccountDataEventContent
	if strictjson.Decode(rawSecret, &secret, false) != nil || len(secret.Encrypted) > 32 {
		return nil, ErrExistingRecovery
	}
	d, ok := secret.Encrypted[id]
	clearLen := base64.RawStdEncoding.EncodedLen(ed25519.SeedSize)
	paddedLen := base64.StdEncoding.EncodedLen(ed25519.SeedSize)
	if !ok || !decodeExistingSecret(d.IV, 16) || !decodeExistingSecret(d.MAC, 32) ||
		!(decodeExistingSecret(d.Ciphertext, clearLen) || decodeExistingSecret(d.Ciphertext, paddedLen)) {
		return nil, ErrExistingRecovery
	}
	seed, err := secret.Decrypt(kind, k)
	if err != nil || len(seed) != ed25519.SeedSize {
		clear(seed)
		return nil, ErrExistingRecovery
	}
	return seed, nil
}

// CrossSignUploadedDevice completes the existing-authority branch of Go
// enrollment after a dedicated device's public keys are uploaded. It never
// enrolls a login, overwrites device keys, resets cross signing, changes
// recovery/backup, or claims readiness before a fresh read sees the signature.
func CrossSignUploadedDevice(ctx context.Context, auth *focus.Authorization, store crypto.Store, lease Lease, host Pin, credential RecoveryCredential) (trust.ValidatedDevice, trust.Result, error) {
	empty := func(err error) (trust.ValidatedDevice, trust.Result, error) {
		return trust.ValidatedDevice{}, trust.Result{}, err
	}
	if ctx == nil || ctx.Err() != nil || auth == nil || store == nil || lease == nil || !lease.Live() {
		return empty(ErrNotPrepared)
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	owner := func() bool { return ctx.Err() == nil && lease.Live() }
	account, e := store.GetAccount(ctx)
	if e != nil || !owner() || !sameAccount(account, host) || host.Master == ([32]byte{}) {
		return empty(ErrNotPrepared)
	}
	lane, e := auth.OpenDeviceProvisioning(ctx, host.User, host.Device, owner)
	if e != nil {
		return empty(e)
	}
	pre, e := lane.OwnKeys(ctx)
	if e != nil {
		return empty(e)
	}
	proof, e := trust.InspectEnrollmentDevice(trust.EnrollmentOwner{
		User: host.User, Device: host.Device, Signing: host.Signing, Identity: host.Identity, Master: host.Master,
	}, pre)
	if e != nil {
		return empty(e)
	}
	key, metadata, secret, e := lane.RecoveryDocuments(ctx)
	if e != nil {
		return empty(errors.Join(ErrExistingRecovery, e))
	}
	seed, e := recoverSelfSigning(key, metadata, secret, credential)
	if e != nil {
		return empty(e)
	}
	defer clear(seed)
	req, e := proof.SignatureRequest(seed)
	if e != nil || !owner() {
		return empty(ErrExistingRecovery)
	}
	var sent error
	if !proof.AlreadySigned() {
		sent = lane.UploadOwnDeviceSignature(ctx, proof.SelfSigner(), req)
	}
	// Even an ambiguous write can be reconciled by a fresh verified read,
	// never a blind retry or a server's unsigned success claim.
	post, e := lane.OwnKeys(ctx)
	if e != nil {
		return empty(errors.Join(ErrExistingRecovery, sent, e))
	}
	saved, ready, e := proof.Confirm(post)
	if e != nil || !owner() {
		return empty(errors.Join(ErrExistingRecovery, sent, e))
	}
	return saved, ready, nil
}
