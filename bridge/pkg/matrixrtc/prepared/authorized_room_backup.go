package prepared

import (
	"crypto/ecdh"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/backup"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

var ErrRoomBackupScope = errors.New("Megolm backup session is not in the current verified room scope")

type VerifiedRoomBackupTarget struct {
	owner   Pin
	version id.KeyBackupVersion
	public  *ecdh.PublicKey
}

func (t VerifiedRoomBackupTarget) Version() id.KeyBackupVersion { return t.version }

// RoomBackupAuthority carries public bindings only. Runtime backup tasks
// never retain the recovery key or any cross-signing private seed.
type RoomBackupAuthority struct {
	owner   Pin
	public  string
	version id.KeyBackupVersion
	// Only a validated backup private key from the existing protected
	// recovery store may allow a device-signed backup without a master
	// signature. A public-only server query cannot set this flag.
	verifiedExistingPrivate bool
}

func (d InitialKeyDraft) AuthorizeRoomBackup(who focus.DeviceInboxIdentity, pin Pin) (RoomBackupAuthority, error) {
	if d.Validate(who) != nil || who.User != pin.User || who.Device != pin.Device ||
		d.Public[initialKeyTypes[0]] != base64.RawStdEncoding.EncodeToString(pin.Master[:]) {
		return RoomBackupAuthority{}, ErrRoomBackupScope
	}
	return RoomBackupAuthority{owner: pin, public: d.BackupPublic}, nil
}

// WithPinnedVersion prevents a replay of identical auth_data under a
// different server backup version from redirecting later uploads.
func (a RoomBackupAuthority) WithPinnedVersion(version id.KeyBackupVersion) (RoomBackupAuthority, error) {
	if a.public == "" || version == "" || len(version) > 64 || version == "*" ||
		strings.IndexFunc(string(version), func(r rune) bool { return r <= 32 || r >= 127 }) >= 0 {
		return RoomBackupAuthority{}, ErrRoomBackupScope
	}
	a.version = version
	return a, nil
}

func (a RoomBackupAuthority) Observe(who focus.DeviceInboxIdentity, pin Pin, latest []byte) (VerifiedRoomBackupTarget, error) {
	if a.owner != pin || who.User != pin.User || who.Device != pin.Device || a.public == "" || len(latest) > 32<<10 {
		return VerifiedRoomBackupTarget{}, ErrRoomBackupScope
	}
	var response struct {
		Algorithm id.KeyBackupAlgorithm `json:"algorithm"`
		Auth      json.RawMessage       `json:"auth_data"`
		Version   id.KeyBackupVersion   `json:"version"`
	}
	var auth backup.MegolmAuthData
	master := base64.RawStdEncoding.EncodeToString(pin.Master[:])
	if strictjson.Decode(latest, &response, false) != nil || response.Algorithm != id.KeyBackupAlgorithmMegolmBackupV1 ||
		response.Version == "" || (a.version != "" && response.Version != a.version) || strictjson.Decode(response.Auth, &auth, true) != nil || auth.PublicKey.String() != a.public {
		return VerifiedRoomBackupTarget{}, ErrRoomBackupScope
	}
	valid, e := signatures.VerifySignatureJSON(response.Auth, id.UserID(who.User), master, id.Ed25519(master))
	decoded, dErr := base64.RawStdEncoding.Strict().DecodeString(a.public)
	if (!a.verifiedExistingPrivate && (e != nil || !valid)) || dErr != nil {
		return VerifiedRoomBackupTarget{}, ErrRoomBackupScope
	}
	pub, e := ecdh.X25519().NewPublicKey(decoded)
	if e != nil {
		return VerifiedRoomBackupTarget{}, ErrRoomBackupScope
	}
	return VerifiedRoomBackupTarget{pin, response.Version, pub}, nil
}

func (d InitialKeyDraft) VerifiedInitialRoomBackup(who focus.DeviceInboxIdentity, pin Pin, latest []byte) (VerifiedRoomBackupTarget, error) {
	binding, e := d.AuthorizeRoomBackup(who, pin)
	if e != nil {
		return VerifiedRoomBackupTarget{}, e
	}
	return binding.Observe(who, pin, latest)
}

// RoomBackupGrant is a single, verified live Megolm signalling room
// session. It deliberately cannot contain a MatrixRTC media key or list
// arbitrary rows from the device account.
type RoomBackupGrant struct {
	Owner   Pin
	Room    id.RoomID
	Session id.SessionID
	Sender  id.Curve25519
	Signing id.Ed25519
	Current func() bool
}

// EncryptAuthorizedRoomBackup builds only the encrypted per-session Matrix
// backup record. Callers must check Current again at the protected wire
// write and journal the exact ciphertext if they may retry.
func EncryptAuthorizedRoomBackup(target VerifiedRoomBackupTarget, grant RoomBackupGrant, session *crypto.InboundGroupSession) (mautrix.ReqKeyBackupData, error) {
	var none mautrix.ReqKeyBackupData
	if target.public == nil || target.version == "" || target.owner != grant.Owner || grant.Current == nil || !grant.Current() ||
		grant.Room == "" || grant.Session == "" || session == nil || session.Internal == nil ||
		session.RoomID != grant.Room || session.ID() != grant.Session || session.SenderKey != grant.Sender ||
		session.SigningKey != grant.Signing || !decodeExistingSecret(grant.Sender.String(), 32) ||
		!decodeExistingSecret(grant.Signing.String(), 32) || !session.Internal.IsVerified() ||
		session.IsScheduled || session.KeySource != id.KeySourceDirect || len(session.ForwardingChains) != 0 ||
		session.SharedHistory == nil || *session.SharedHistory || session.ReceivedAt.IsZero() || session.MaxAge <= 0 ||
		time.Since(session.ReceivedAt).Milliseconds() >= session.MaxAge || !grant.Current() {
		return none, ErrRoomBackupScope
	}
	index := session.Internal.FirstKnownIndex()
	key, e := session.Internal.Export(index)
	defer clear(key)
	if e != nil || len(key) == 0 || !grant.Current() {
		return none, ErrRoomBackupScope
	}
	enc, e := backup.EncryptSessionDataWithPubkey(target.public, backup.MegolmSessionData{
		Algorithm: id.AlgorithmMegolmV1, ForwardingKeyChain: []string{},
		SenderClaimedKeys: backup.SenderClaimedKeys{Ed25519: grant.Signing}, SenderKey: grant.Sender,
		SessionKey: string(key), SharedHistory: session.SharedHistory,
	})
	if e != nil || !grant.Current() {
		return none, ErrRoomBackupScope
	}
	raw, e := json.Marshal(enc)
	if e != nil || !grant.Current() {
		return none, ErrRoomBackupScope
	}
	return mautrix.ReqKeyBackupData{FirstMessageIndex: int(index), ForwardedCount: 0, IsVerified: true, SessionData: raw}, nil
}
