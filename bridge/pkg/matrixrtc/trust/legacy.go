package trust

import (
	"bytes"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

// LegacyPin is a public observation from the selected ghost's verified
// legacy store. It is not a remote-supplied request or proof that a route
// was ever authorized. Its provenance and ghost scope must be checked by
// the migration entry point before use.
type LegacyPin struct {
	User, Device, Master, Signing, Identity string
	DirectlyVerified, OwnerCrossSigned      bool
}

// VerifyLegacyPin validates a fresh exact-device query against independently
// pinned keys. It does not substitute a key from the query for a missing legacy
// pin. A direct verification without a master is preserved only while the
// fresh query still has no master for that same user.
func VerifyLegacyPin(pin LegacyPin, response []byte) (ValidatedDevice, Result, error) {
	wantSigning, signOK := publicKey(pin.Signing)
	wantIdentity, identityOK := publicKey(pin.Identity)
	_, masterOK := publicKey(pin.Master)
	if pin.User == "" || pin.Device == "" || !signOK || !identityOK ||
		(!pin.DirectlyVerified && !pin.OwnerCrossSigned) ||
		(pin.Master != "" && !masterOK) || (pin.OwnerCrossSigned && !masterOK) ||
		len(response) == 0 || len(response) > 1024*1024 {
		return ValidatedDevice{}, Result{}, ErrUntrusted
	}
	var fresh queryResponse
	if strictjson.Decode(response, &fresh, false) != nil || len(fresh.Failures) != 0 {
		return ValidatedDevice{}, Result{}, ErrUntrusted
	}
	signed := fresh.Devices[pin.User][pin.Device]
	if len(signed) == 0 || len(signed) > 16<<10 {
		return ValidatedDevice{}, Result{}, ErrUntrusted
	}
	record := ValidatedDevice{User: pin.User, Device: pin.Device, SignedDevice: bytes.Clone(signed), MasterKey: pin.Master,
		DirectlyVerified: pin.DirectlyVerified, OwnerCrossSigned: pin.OwnerCrossSigned}
	confirmed, err := checkDevice(record, fresh)
	if err != nil || confirmed.Proof.SigningKey != wantSigning || confirmed.Proof.IdentityKey != wantIdentity {
		return ValidatedDevice{}, Result{}, ErrUntrusted
	}
	return record, confirmed, nil
}
