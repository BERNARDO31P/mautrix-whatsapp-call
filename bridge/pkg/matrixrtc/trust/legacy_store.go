package trust

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/zeebo/blake3"
	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/pbkdf2"
)

const legacyTrustRowLimit = 32 << 10

// ErrLegacyNotVerified distinguishes a valid negative trust record from corrupt or unrecognized state.
var ErrLegacyNotVerified = fmt.Errorf("%w: legacy device was not verified", ErrUntrusted)

// ReadLegacyPublicPin reads two public trust records for one exact device from
// a verified Matrix Rust SDK 0.20 crypto store. The caller must first pin the
// read-only store to its native readiness marker, ghost and original device.
// No account pickle, token, secret table, or historical room key is queried.
// This reader does not authorize a room or maintain runtime crypto state.
func ReadLegacyPublicPin(ctx context.Context, db *sql.DB, passphrase []byte, ghost, user, device string) (LegacyPin, error) {
	return readLegacyPublicPin(ctx, db, passphrase, ghost, user, device, nil)
}

// LegacyStoreProof can be checked after the original writer stops, without
// reopening a passphrase or reading any unrelated/personal record.
type LegacyStoreProof struct {
	CipherSHA  string `json:"cipher_sha256"`
	DeviceUser string `json:"device_user"`
	DeviceID   string `json:"device_id"`
	DeviceSHA  string `json:"device_sha256"`
	PeerUser   string `json:"peer_user"`
	PeerSHA    string `json:"peer_sha256,omitempty"`
	GhostUser  string `json:"ghost_user,omitempty"`
	GhostSHA   string `json:"ghost_sha256,omitempty"`
}

func pinSHA(data []byte) string {
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

func ReadLegacyPinWithProof(ctx context.Context, db *sql.DB, passphrase []byte, ghost, user, device string) (LegacyPin, LegacyStoreProof, error) {
	var p LegacyStoreProof
	pin, e := readLegacyPublicPin(ctx, db, passphrase, ghost, user, device, &p)
	if e != nil {
		return LegacyPin{}, LegacyStoreProof{}, e
	}
	return pin, p, nil
}

func readLegacyPublicPin(ctx context.Context, db *sql.DB, passphrase []byte, ghost, user, device string, proof *LegacyStoreProof) (LegacyPin, error) {
	if ctx == nil || ctx.Err() != nil || db == nil || len(passphrase) < 1 || len(passphrase) > 4096 ||
		len(ghost) < 3 || len(ghost) > 512 || ghost[0] != '@' || ghost == user ||
		len(user) < 3 || len(user) > 512 || user[0] != '@' || len(device) < 1 || len(device) > 255 || device == "*" {
		return LegacyPin{}, ErrUntrusted
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	tx, e := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		return LegacyPin{}, ErrUntrusted
	}
	defer tx.Rollback()
	var encrypted, cipher, version []byte
	if tx.QueryRowContext(ctx, "SELECT value FROM kv WHERE key='version' AND length(value)=1").Scan(&version) != nil ||
		!bytes.Equal(version, []byte{19}) ||
		tx.QueryRowContext(ctx, "SELECT value FROM kv WHERE key='cipher' AND length(value)<=2048").Scan(&cipher) != nil {
		return LegacyPin{}, ErrUntrusted
	}
	keys, e := legacyStoreCipher(cipher, passphrase)
	if e != nil || ctx.Err() != nil {
		return LegacyPin{}, ErrUntrusted
	}
	defer clear(keys)
	deviceUser, deviceID := legacyKeyHash(keys[32:], "device", user), legacyKeyHash(keys[32:], "device", device)
	peerUser := legacyKeyHash(keys[32:], "identity", user)
	stamp := LegacyStoreProof{CipherSHA: pinSHA(cipher), DeviceUser: hex.EncodeToString(deviceUser), DeviceID: hex.EncodeToString(deviceID),
		PeerUser: hex.EncodeToString(peerUser)}
	if tx.QueryRowContext(ctx, "SELECT data FROM device WHERE user_id=?1 AND device_id=?2 AND length(data)<=32768",
		deviceUser, deviceID).Scan(&encrypted) != nil {
		return LegacyPin{}, ErrUntrusted
	}
	stamp.DeviceSHA = pinSHA(encrypted)
	raw, e := legacyTrustDecrypt(keys[:32], encrypted)
	if e != nil {
		return LegacyPin{}, ErrUntrusted
	}
	defer clear(raw)
	pin, body, e := legacyPublicDevice(raw, user, device)
	if e != nil {
		return LegacyPin{}, ErrUntrusted
	}
	var identity, count int
	if tx.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(MAX(length(data)),0) FROM identity WHERE user_id=?1",
		peerUser).Scan(&count, &identity) != nil || count > 1 || identity > legacyTrustRowLimit {
		return LegacyPin{}, ErrUntrusted
	}
	if count == 0 {
		if pin.DirectlyVerified && ctx.Err() == nil {
			if proof != nil {
				*proof = stamp
			}
			return pin, nil
		}
		return LegacyPin{}, ErrLegacyNotVerified
	}
	if e = tx.QueryRowContext(ctx, "SELECT data FROM identity WHERE user_id=?1 AND length(data)<=32768",
		peerUser).Scan(&encrypted); e != nil {
		return LegacyPin{}, ErrUntrusted
	}
	stamp.PeerSHA = pinSHA(encrypted)
	rawIdentity, e := legacyTrustDecrypt(keys[:32], encrypted)
	if e != nil {
		return LegacyPin{}, ErrUntrusted
	}
	defer clear(rawIdentity)
	identityProof, e := legacyPublicIdentity(rawIdentity, body, user)
	if e != nil || ctx.Err() != nil {
		return LegacyPin{}, ErrUntrusted
	}
	if identityProof.needsGhostSignature {
		// Match the pinned SDK's verification latch and changed-master
		// branch using only the old ghost's *public* identity. A new
		// pinned master without its original approval cannot pass.
		ghostUser := legacyKeyHash(keys[32:], "identity", ghost)
		if tx.QueryRowContext(ctx, "SELECT data FROM identity WHERE user_id=?1 AND length(data)<=32768",
			ghostUser).Scan(&encrypted) != nil {
			return LegacyPin{}, ErrUntrusted
		}
		stamp.GhostUser, stamp.GhostSHA = hex.EncodeToString(ghostUser), pinSHA(encrypted)
		own, e := legacyTrustDecrypt(keys[:32], encrypted)
		if e != nil {
			return LegacyPin{}, ErrUntrusted
		}
		defer clear(own)
		if !legacyGhostSignedMaster(own, ghost, identityProof.masterBody) {
			return LegacyPin{}, ErrUntrusted
		}
	}
	if ctx.Err() != nil {
		return LegacyPin{}, ErrUntrusted
	}
	if !pin.DirectlyVerified && !identityProof.ownerSigned {
		return LegacyPin{}, ErrLegacyNotVerified
	}
	pin.Master, pin.OwnerCrossSigned = identityProof.master, identityProof.ownerSigned
	if proof != nil {
		*proof = stamp
	}
	return pin, nil
}

func parseLegacyHex(s string) ([]byte, bool) {
	if len(s) != 64 {
		return nil, false
	}
	raw, e := hex.DecodeString(s)
	return raw, e == nil
}

// RecheckLegacyStoreProof detects drift in the exact legacy trust records used
// to make a migration decision. It must be called on the previously verified
// same store inode, not an arbitrary backup selected by a caller.
func RecheckLegacyStoreProof(ctx context.Context, db *sql.DB, proof LegacyStoreProof) error {
	if ctx == nil || ctx.Err() != nil || db == nil {
		return ErrUntrusted
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	tx, e := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		return ErrUntrusted
	}
	defer tx.Rollback()
	var raw []byte
	if tx.QueryRowContext(ctx, "SELECT value FROM kv WHERE key='version' AND length(value)=1").Scan(&raw) != nil ||
		!bytes.Equal(raw, []byte{19}) ||
		tx.QueryRowContext(ctx, "SELECT value FROM kv WHERE key='cipher' AND length(value)<=2048").Scan(&raw) != nil ||
		pinSHA(raw) != proof.CipherSHA {
		return ErrUntrusted
	}
	deviceUser, uok := parseLegacyHex(proof.DeviceUser)
	deviceID, dok := parseLegacyHex(proof.DeviceID)
	peerUser, pok := parseLegacyHex(proof.PeerUser)
	if !uok || !dok || !pok || tx.QueryRowContext(ctx, "SELECT data FROM device WHERE user_id=?1 AND device_id=?2 AND length(data)<=32768", deviceUser, deviceID).Scan(&raw) != nil || pinSHA(raw) != proof.DeviceSHA {
		return ErrUntrusted
	}
	checkIdentity := func(user []byte, expected string) bool {
		var exists int
		if tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM identity WHERE user_id=?1", user).Scan(&exists) != nil {
			return false
		}
		if expected == "" {
			return exists == 0
		}
		if exists != 1 {
			return false
		}
		return tx.QueryRowContext(ctx, "SELECT data FROM identity WHERE user_id=?1 AND length(data)<=32768", user).Scan(&raw) == nil && pinSHA(raw) == expected
	}
	if !checkIdentity(peerUser, proof.PeerSHA) {
		return ErrUntrusted
	}
	if proof.GhostUser == "" {
		if proof.GhostSHA != "" {
			return ErrUntrusted
		}
	} else if ghostUser, ok := parseLegacyHex(proof.GhostUser); !ok || proof.GhostSHA == "" || !checkIdentity(ghostUser, proof.GhostSHA) {
		return ErrUntrusted
	}
	if ctx.Err() != nil {
		return ErrUntrusted
	}
	return nil
}

func rawMPFields(raw []byte, max int) (map[string]msgpack.RawMessage, error) {
	if len(raw) == 0 || len(raw) > legacyTrustRowLimit {
		return nil, ErrUntrusted
	}
	reader := bytes.NewReader(raw)
	dec := msgpack.NewDecoder(reader)
	n, e := dec.DecodeMapLen()
	if e != nil || n < 1 || n > max {
		return nil, ErrUntrusted
	}
	m := make(map[string]msgpack.RawMessage, n)
	for i := 0; i < n; i++ {
		k, e := dec.DecodeString()
		if e != nil || k == "" || len(k) > 768 {
			return nil, ErrUntrusted
		}
		if _, exists := m[k]; exists {
			return nil, ErrUntrusted
		}
		v, e := dec.DecodeRaw()
		if e != nil {
			return nil, ErrUntrusted
		}
		m[k] = v
	}
	if reader.Len() != 0 {
		return nil, ErrUntrusted
	}
	return m, nil
}

func mpInto(raw []byte, target any) bool {
	if len(raw) == 0 || len(raw) > legacyTrustRowLimit {
		return false
	}
	r := bytes.NewReader(raw)
	return msgpack.NewDecoder(r).Decode(target) == nil && r.Len() == 0
}

func fixedMPByteArray(raw []byte, n int) ([]byte, bool) {
	r := bytes.NewReader(raw)
	d := msgpack.NewDecoder(r)
	size, e := d.DecodeArrayLen()
	if e != nil || size != n {
		return nil, false
	}
	out := make([]byte, n)
	for i := range out {
		value, e := d.DecodeUint64()
		if e != nil || value > 255 {
			return nil, false
		}
		out[i] = byte(value)
	}
	return out, r.Len() == 0
}

func legacyStoreCipher(raw, passphrase []byte) ([]byte, error) {
	top, err := rawMPFields(raw, 2)
	if err != nil || len(top) != 2 {
		return nil, ErrUntrusted
	}
	kdf, err := rawMPFields(top["kdf_info"], 1)
	if err != nil {
		return nil, ErrUntrusted
	}
	config, err := rawMPFields(kdf["Pbkdf2ToChaCha20Poly1305"], 2)
	if err != nil || len(config) != 2 {
		return nil, ErrUntrusted
	}
	var rounds uint64
	salt, ok := fixedMPByteArray(config["kdf_salt"], 32)
	if !ok || !mpInto(config["rounds"], &rounds) || rounds < 10000 || rounds > 1000000 {
		return nil, ErrUntrusted
	}
	wrapped, err := rawMPFields(top["ciphertext_info"], 1)
	if err != nil {
		return nil, ErrUntrusted
	}
	row, err := rawMPFields(wrapped["ChaCha20Poly1305"], 2)
	if err != nil || len(row) != 2 {
		return nil, ErrUntrusted
	}
	nonce, ok := fixedMPByteArray(row["nonce"], chacha20poly1305.NonceSizeX)
	encrypted, cipherOK := fixedMPByteArray(row["ciphertext"], 64+chacha20poly1305.Overhead)
	if !ok || !cipherOK {
		return nil, ErrUntrusted
	}
	key := pbkdf2.Key(passphrase, salt, int(rounds), 32, sha256.New)
	defer clear(key)
	aead, e := chacha20poly1305.NewX(key)
	if e != nil {
		return nil, ErrUntrusted
	}
	keys, e := aead.Open(nil, nonce, encrypted, nil)
	if e != nil || len(keys) != 64 {
		clear(keys)
		return nil, ErrUntrusted
	}
	return keys, nil
}

func legacyKeyHash(seed []byte, table, value string) []byte {
	var key [32]byte
	blake3.DeriveKey(table, seed, key[:])
	h, _ := blake3.NewKeyed(key[:]) // fixed 32-byte key
	clear(key[:])
	_, _ = io.WriteString(h, value)
	return h.Sum(nil)
}

func legacyTrustDecrypt(key, raw []byte) ([]byte, error) {
	m, err := rawMPFields(raw, 3)
	if err != nil || len(m) != 3 {
		return nil, ErrUntrusted
	}
	nonce, ok := fixedMPByteArray(m["nonce"], chacha20poly1305.NonceSizeX)
	var version uint64
	var ciphertext []byte
	if !ok || !mpInto(m["version"], &version) || version != 1 ||
		!mpInto(m["ciphertext"], &ciphertext) || len(ciphertext) <= chacha20poly1305.Overhead {
		return nil, ErrUntrusted
	}
	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, ErrUntrusted
	}
	out, err := aead.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, ErrUntrusted
	}
	return out, nil
}

func mpPublicJSON(raw []byte) (json.RawMessage, error) {
	m, err := rawMPFields(raw, 32)
	if err != nil {
		return nil, err
	}
	// Matrix signatures cover all serialized stable fields, not just the
	// subset used for call routing. JSON conversion is lossless for the
	// stored public key object; signing verifies it before returning a pin.
	out := make(map[string]any, len(m))
	for k, body := range m {
		var field any
		if !mpInto(body, &field) {
			return nil, ErrUntrusted
		}
		out[k] = field
	}
	data, err := json.Marshal(out)
	if err != nil || len(data) > 16<<10 {
		return nil, ErrUntrusted
	}
	return data, nil
}

func legacyPublicDevice(row []byte, user, device string) (LegacyPin, json.RawMessage, error) {
	fields, e := rawMPFields(row, 16)
	if e != nil {
		return LegacyPin{}, nil, ErrUntrusted
	}
	var deleted bool
	var state string
	if !mpInto(fields["deleted"], &deleted) || !mpInto(fields["trust_state"], &state) {
		return LegacyPin{}, nil, ErrUntrusted
	}
	if deleted || state == "BlackListed" {
		return LegacyPin{}, nil, ErrLegacyNotVerified
	}
	if state != "Verified" && state != "Unset" && state != "Ignored" {
		return LegacyPin{}, nil, ErrUntrusted
	}
	body, e := mpPublicJSON(fields["device_keys"])
	var keys deviceKeys
	if e != nil || json.Unmarshal(body, &keys) != nil || keys.User != user || keys.Device != device {
		return LegacyPin{}, nil, ErrUntrusted
	}
	ed, curve := keys.Keys["ed25519:"+device], keys.Keys["curve25519:"+device]
	_, signOK := publicKey(ed)
	_, curveOK := publicKey(curve)
	if !signOK || !curveOK || !verify(body, user, device, ed) {
		return LegacyPin{}, nil, ErrUntrusted
	}
	return LegacyPin{User: user, Device: device, Signing: ed, Identity: curve, DirectlyVerified: state == "Verified"}, body, nil
}

type legacyIdentityProof struct {
	master                           string
	masterBody                       json.RawMessage
	ownerSigned, needsGhostSignature bool
}

func legacyPublicIdentity(row []byte, deviceBody json.RawMessage, user string) (legacyIdentityProof, error) {
	top, e := rawMPFields(row, 1)
	if e != nil {
		return legacyIdentityProof{}, ErrUntrusted
	}
	fields, e := rawMPFields(top["Other"], 8)
	if e != nil {
		return legacyIdentityProof{}, ErrUntrusted
	}
	var version, owner string
	var wasVerified bool
	if !mpInto(fields["version"], &version) || version != "2" ||
		!mpInto(fields["user_id"], &owner) || owner != user ||
		!mpInto(fields["previously_verified"], &wasVerified) {
		return legacyIdentityProof{}, ErrUntrusted
	}
	master, e1 := mpPublicJSON(fields["master_key"])
	pinned, e2 := mpPublicJSON(fields["pinned_master_key"])
	signing, e3 := mpPublicJSON(fields["self_signing_key"])
	if e1 != nil || e2 != nil || e3 != nil {
		return legacyIdentityProof{}, ErrUntrusted
	}
	a, ok1 := crossKeyID(master, user, "master")
	b, ok2 := crossKeyID(pinned, user, "master")
	self, ok3 := crossKeyID(signing, user, "self_signing")
	if !ok1 || !ok2 || !ok3 || !verify(signing, user, a, a) {
		return legacyIdentityProof{}, ErrUntrusted
	}
	return legacyIdentityProof{master: a, masterBody: master, ownerSigned: verify(deviceBody, user, self, self),
		needsGhostSignature: wasVerified || a != b}, nil
}

func legacyGhostSignedMaster(own []byte, ghost string, observed json.RawMessage) bool {
	top, e := rawMPFields(own, 1)
	if e != nil {
		return false
	}
	fields, e := rawMPFields(top["Own"], 8)
	if e != nil {
		return false
	}
	var user, state string
	if !mpInto(fields["user_id"], &user) || user != ghost ||
		!mpInto(fields["verified"], &state) || state != "Verified" {
		return false
	}
	master, e1 := mpPublicJSON(fields["master_key"])
	userSigning, e2 := mpPublicJSON(fields["user_signing_key"])
	a, ok1 := crossKeyID(master, ghost, "master")
	us, ok2 := crossKeyID(userSigning, ghost, "user_signing")
	return e1 == nil && e2 == nil && ok1 && ok2 &&
		verify(userSigning, ghost, a, a) && verify(observed, ghost, us, us)
}
