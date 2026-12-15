package prepared

import (
	"encoding/json"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/event"
)

// InitialDeviceSignature verifies the complete new authority then computes
// only the existing device's self-signing request. It cannot send it.
func (d InitialKeyDraft) InitialDeviceSignature(who focus.DeviceInboxIdentity, pin Pin, raw []byte) (string, map[string]map[string]json.RawMessage, bool, error) {
	if d.ConfirmInitialSigningDocuments(who, pin, raw) != nil {
		return "", nil, false, ErrInitialKeyDraft
	}
	proof, err := trust.InspectEnrollmentDevice(trust.EnrollmentOwner{
		User: pin.User, Device: pin.Device, Signing: pin.Signing, Identity: pin.Identity, Master: pin.Master,
	}, raw)
	if err != nil {
		return "", nil, false, err
	}
	meta, e := json.Marshal(d.Metadata)
	if e != nil {
		return "", nil, false, ErrInitialKeyDraft
	}
	defer clear(meta)
	secret, e := json.Marshal(d.Secrets[event.AccountDataCrossSigningSelf.Type])
	if e != nil {
		return "", nil, false, ErrInitialKeyDraft
	}
	defer clear(secret)
	seed, e := recoverSelfSigning(d.KeyID, meta, secret, RecoveryCredential{Kind: RecoveryKey, Secret: d.Recovery})
	if e != nil {
		return "", nil, false, e
	}
	defer clear(seed)
	request, e := proof.SignatureRequest(seed)
	if e != nil {
		return "", nil, false, e
	}
	return proof.SelfSigner(), request, proof.AlreadySigned(), nil
}

func (d InitialKeyDraft) ConfirmInitialEnrollment(who focus.DeviceInboxIdentity, pin Pin, raw []byte) (GoEnrollmentProof, error) {
	if d.ConfirmInitialSigningDocuments(who, pin, raw) != nil {
		return GoEnrollmentProof{}, ErrInitialKeyDraft
	}
	proof, e := trust.InspectEnrollmentDevice(trust.EnrollmentOwner{
		User: pin.User, Device: pin.Device, Signing: pin.Signing, Identity: pin.Identity, Master: pin.Master,
	}, raw)
	if e != nil {
		return GoEnrollmentProof{}, e
	}
	saved, fresh, e := proof.Confirm(raw)
	if e != nil {
		return GoEnrollmentProof{}, e
	}
	return GoEnrollmentProof{Pin: pin, Device: saved, Fresh: fresh}, nil
}
