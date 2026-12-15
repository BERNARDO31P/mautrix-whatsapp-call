package prepared

import (
	"crypto/ed25519"
	"encoding/base64"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

// InitialSigningDocuments constructs the three Matrix-standard public
// documents without sending them. A reserved Olm account must sign its
// exact master document, and the master signs the two limited-use keys.
// Its account public key must come from the same durable enrollment as pin.
func (d InitialKeyDraft) InitialSigningDocuments(who focus.DeviceInboxIdentity, pin Pin, signMaster func(mautrix.CrossSigningKeys) (string, error)) (mautrix.UploadCrossSigningKeysReq[any], error) {
	var result mautrix.UploadCrossSigningKeysReq[any]
	enc := base64.RawStdEncoding
	if d.Validate(who) != nil || pin.User != who.User || pin.Device != who.Device ||
		pin.Signing == ([32]byte{}) || enc.EncodeToString(pin.Master[:]) != d.Public[initialKeyTypes[0]] ||
		signMaster == nil {
		return result, ErrInitialKeyDraft
	}
	key, err := d.Metadata.VerifyRecoveryKey(d.KeyID, d.Recovery)
	if key != nil {
		defer clear(key.Key)
	}
	if err != nil || key == nil {
		return result, ErrInitialKeyDraft
	}
	master := d.Secrets[initialKeyTypes[0]]
	seed, err := master.Decrypt(initialKeyTypes[0], key)
	if err != nil || len(seed) != ed25519.SeedSize {
		clear(seed)
		return result, ErrInitialKeyDraft
	}
	masterSigner := ed25519.NewKeyFromSeed(seed)
	clear(seed)
	defer clear(masterSigner)

	user := id.UserID(who.User)
	masterKey, deviceKey := d.Public[initialKeyTypes[0]], enc.EncodeToString(pin.Signing[:])
	documents := []*mautrix.CrossSigningKeys{&result.Master, &result.SelfSigning, &result.UserSigning}
	usage := [...]id.CrossSigningUsage{id.XSUsageMaster, id.XSUsageSelfSigning, id.XSUsageUserSigning}
	for i, kind := range initialKeyTypes {
		pk := d.Public[kind]
		documents[i].UserID = user
		documents[i].Usage = []id.CrossSigningUsage{usage[i]}
		documents[i].Keys = map[id.KeyID]id.Ed25519{id.NewKeyID(id.KeyAlgorithmEd25519, pk): id.Ed25519(pk)}
	}
	for i, doc := range documents {
		pub, signerID := masterKey, masterKey
		var sig string
		if i == 0 {
			pub, signerID = deviceKey, who.Device
			// Do not give the callback mutable access to our own document.
			copy := *doc
			copy.Usage = []id.CrossSigningUsage{id.XSUsageMaster}
			copy.Keys = map[id.KeyID]id.Ed25519{id.NewKeyID(id.KeyAlgorithmEd25519, masterKey): id.Ed25519(masterKey)}
			sig, err = signMaster(copy)
		} else {
			var wire []byte
			wire, err = canonicaljson.Marshal(doc)
			if err == nil {
				sig = enc.EncodeToString(ed25519.Sign(masterSigner, wire))
			}
		}
		if err != nil || !decodeExistingSecret(sig, ed25519.SignatureSize) {
			return mautrix.UploadCrossSigningKeysReq[any]{}, ErrInitialKeyDraft
		}
		doc.Signatures = signatures.NewSingleSignature(user, id.KeyAlgorithmEd25519, signerID, sig)
		ok, err := signatures.VerifySignatureJSON(doc, user, signerID, id.Ed25519(pub))
		if err != nil || !ok {
			return mautrix.UploadCrossSigningKeysReq[any]{}, ErrInitialKeyDraft
		}
	}
	return result, nil
}
