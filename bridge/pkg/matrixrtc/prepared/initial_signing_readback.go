package prepared

import (
	"encoding/base64"
	"encoding/json"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

// ConfirmInitialSigningDocuments checks a fresh authenticated /keys/query
// response for the exact three signed draft keys and exact persisted Olm
// device. This reconciles an upload's visible result; a partial result,
// unrelated key or failure is never permission to retry an upload.
func (d InitialKeyDraft) ConfirmInitialSigningDocuments(who focus.DeviceInboxIdentity, pin Pin, response []byte) error {
	enc := base64.RawStdEncoding
	if d.Validate(who) != nil || pin.User != who.User || pin.Device != who.Device ||
		d.Public[initialKeyTypes[0]] != enc.EncodeToString(pin.Master[:]) || len(response) > 512<<10 {
		return ErrInitialKeyDraft
	}
	inspected, err := trust.InspectEnrollmentDevice(trust.EnrollmentOwner{
		User: pin.User, Device: pin.Device, Signing: pin.Signing, Identity: pin.Identity, Master: pin.Master,
	}, response)
	if err != nil || inspected.SelfSigner() != d.Public[initialKeyTypes[1]] {
		return ErrInitialKeyDraft
	}
	var results struct {
		Master map[string]json.RawMessage `json:"master_keys"`
		Self   map[string]json.RawMessage `json:"self_signing_keys"`
		User   map[string]json.RawMessage `json:"user_signing_keys"`
	}
	if strictjson.Decode(response, &results, false) != nil {
		return ErrInitialKeyDraft
	}
	sets := [...]map[string]json.RawMessage{results.Master, results.Self, results.User}
	uses := [...]id.CrossSigningUsage{id.XSUsageMaster, id.XSUsageSelfSigning, id.XSUsageUserSigning}
	for i, keys := range sets {
		raw := keys[who.User]
		var actual mautrix.CrossSigningKeys
		pk := id.Ed25519(d.Public[initialKeyTypes[i]])
		if len(keys) != 1 || len(raw) == 0 || len(raw) > 16<<10 ||
			strictjson.Decode(raw, &actual, true) != nil ||
			actual.UserID != id.UserID(who.User) || len(actual.Usage) != 1 || actual.Usage[0] != uses[i] ||
			len(actual.Keys) != 1 || actual.Keys[id.NewKeyID(id.KeyAlgorithmEd25519, pk.String())] != pk {
			return ErrInitialKeyDraft
		}
		root := enc.EncodeToString(pin.Master[:])
		signer, public := root, root
		if i == 0 {
			signer, public = who.Device, enc.EncodeToString(pin.Signing[:])
		}
		ok, e := signatures.VerifySignatureJSON(raw, id.UserID(who.User), signer, id.Ed25519(public))
		if e != nil || !ok {
			return ErrInitialKeyDraft
		}
	}
	return nil
}
