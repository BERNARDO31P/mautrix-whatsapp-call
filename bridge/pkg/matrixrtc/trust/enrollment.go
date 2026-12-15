package trust

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/id"
)

var ErrEnrollmentProof = errors.New("existing cross-signing authority does not match this prepared Go device")

// EnrollmentOwner comes from the local Go account and an independently
// approved existing cross-signing master, not from the server response.
type EnrollmentOwner struct {
	User, Device              string
	Signing, Identity, Master [32]byte
}

type enrollmentDevice struct {
	User       string                       `json:"user_id"`
	Device     string                       `json:"device_id"`
	Algorithms []id.Algorithm               `json:"algorithms"`
	Keys       map[string]string            `json:"keys"`
	Signatures map[string]map[string]string `json:"signatures"`
	Unsigned   json.RawMessage              `json:"unsigned,omitempty"`
}

// EnrollmentProof is for the uploaded keys of one newly prepared Go
// device. It is not a ready marker and does not authorize a master reset.
type EnrollmentProof struct {
	owner            EnrollmentOwner
	original         json.RawMessage
	message          []byte
	master, self     string
	hasSelfSignature bool
}

func (p EnrollmentProof) SelfSigner() string  { return p.self }
func (p EnrollmentProof) AlreadySigned() bool { return p.hasSelfSignature }

func encoded(k [32]byte) string { return base64.RawStdEncoding.EncodeToString(k[:]) }

// EnrollmentAuthority checks the existing pinned authority even if the
// newly requested Go device has not published its public keys yet.
type EnrollmentAuthority struct {
	SelfSigner    string
	DevicePresent bool
}

func InspectEnrollmentAuthority(user, device string, pinnedMaster [32]byte, response []byte) (EnrollmentAuthority, error) {
	var result EnrollmentAuthority
	if user == "" || device == "" || len(user) > 512 || len(device) > 255 || pinnedMaster == ([32]byte{}) || len(response) > 512<<10 {
		return result, ErrEnrollmentProof
	}
	var q queryResponse
	if strictjson.Decode(response, &q, false) != nil || len(q.Failures) != 0 ||
		len(q.Devices) > 1 || len(q.Devices) != lenIfPresent(q.Devices, user) ||
		len(q.Devices[user]) > 1 || len(q.Devices[user]) != lenIfPresent(q.Devices[user], device) ||
		len(q.Masters) != 1 || len(q.SelfSigning) != 1 {
		return result, ErrEnrollmentProof
	}
	// A published null/broken record still counts as occupied; it isn't
	// permission to send device keys for an apparently missing identity.
	_, present := q.Devices[user][device]
	root, ok := crossKeyID(q.Masters[user], user, "master")
	self, valid := crossKeyID(q.SelfSigning[user], user, "self_signing")
	if !ok || !valid || root != encoded(pinnedMaster) || self == root ||
		!verify(q.SelfSigning[user], user, root, root) {
		return result, ErrEnrollmentProof
	}
	return EnrollmentAuthority{SelfSigner: self, DevicePresent: present}, nil
}

func lenIfPresent[V any](m map[string]V, key string) int {
	if _, ok := m[key]; ok {
		return 1
	}
	return 0
}

func InspectEnrollmentDevice(owner EnrollmentOwner, response []byte) (EnrollmentProof, error) {
	var p EnrollmentProof
	if owner.User == "" || owner.Device == "" || len(owner.User) > 512 || len(owner.Device) > 255 ||
		owner.Master == ([32]byte{}) || owner.Signing == ([32]byte{}) || owner.Identity == ([32]byte{}) ||
		owner.Master == owner.Signing || len(response) > 512<<10 {
		return p, ErrEnrollmentProof
	}
	authority, e := InspectEnrollmentAuthority(owner.User, owner.Device, owner.Master, response)
	if e != nil || !authority.DevicePresent {
		return p, ErrEnrollmentProof
	}
	var q queryResponse
	if strictjson.Decode(response, &q, false) != nil {
		return p, ErrEnrollmentProof
	}
	observed := q.Devices[owner.User][owner.Device]
	var device enrollmentDevice
	if strictjson.Decode(observed, &device, true) != nil || device.User != owner.User || device.Device != owner.Device ||
		len(device.Keys) != 2 || device.Keys["ed25519:"+owner.Device] != encoded(owner.Signing) ||
		device.Keys["curve25519:"+owner.Device] != encoded(owner.Identity) ||
		len(device.Algorithms) != 2 || !slices.Contains(device.Algorithms, id.AlgorithmOlmV1) || !slices.Contains(device.Algorithms, id.AlgorithmMegolmV1) ||
		!verify(observed, owner.User, owner.Device, encoded(owner.Signing)) {
		return p, ErrEnrollmentProof
	}
	root, self := encoded(owner.Master), authority.SelfSigner
	if self == encoded(owner.Signing) {
		return p, ErrEnrollmentProof
	}
	var object map[string]json.RawMessage
	if strictjson.Decode(observed, &object, false) != nil || object == nil {
		return p, ErrEnrollmentProof
	}
	delete(object, "unsigned")
	delete(object, "signatures")
	signable, e := canonicaljson.Marshal(object)
	if e != nil {
		return p, ErrEnrollmentProof
	}
	return EnrollmentProof{
		owner: owner, original: bytes.Clone(observed), message: signable, master: root, self: self,
		hasSelfSignature: verify(observed, owner.User, self, self),
	}, nil
}

// SignatureRequest recovers authority only by matching the already-published
// self signing key, then signs exactly the prepared, already-uploaded device.
// It returns no raw key material. Only this device's signature goes on wire.
func (p EnrollmentProof) SignatureRequest(seed []byte) (map[string]map[string]json.RawMessage, error) {
	if p.self == "" || len(p.message) == 0 || len(seed) != ed25519.SeedSize {
		return nil, ErrEnrollmentProof
	}
	priv := ed25519.NewKeyFromSeed(seed)
	defer clear(priv)
	if base64.RawStdEncoding.EncodeToString(priv.Public().(ed25519.PublicKey)) != p.self {
		return nil, ErrEnrollmentProof
	}
	var object map[string]json.RawMessage
	if strictjson.Decode(p.message, &object, false) != nil {
		return nil, ErrEnrollmentProof
	}
	sig := ed25519.Sign(priv, p.message)
	data, e := json.Marshal(map[string]map[string]string{p.owner.User: {"ed25519:" + p.self: base64.RawStdEncoding.EncodeToString(sig)}})
	if e != nil {
		return nil, ErrEnrollmentProof
	}
	object["signatures"] = data
	signed, e := json.Marshal(object)
	if e != nil || !verify(signed, p.owner.User, p.self, p.self) {
		return nil, ErrEnrollmentProof
	}
	return map[string]map[string]json.RawMessage{p.owner.User: {p.owner.Device: signed}}, nil
}

// Confirm checks fresh homeserver visibility of the actual signature. An
// HTTP response to signatures/upload does not establish visibility alone.
func (p EnrollmentProof) Confirm(response []byte) (ValidatedDevice, Result, error) {
	fresh, e := InspectEnrollmentDevice(p.owner, response)
	if e != nil || !fresh.hasSelfSignature || fresh.master != p.master || fresh.self != p.self || !bytes.Equal(fresh.message, p.message) {
		return ValidatedDevice{}, Result{}, ErrEnrollmentProof
	}
	saved := ValidatedDevice{User: p.owner.User, Device: p.owner.Device, SignedDevice: fresh.original, MasterKey: p.master, OwnerCrossSigned: true}
	result, e := Check(saved, response)
	if e != nil {
		return ValidatedDevice{}, Result{}, e
	}
	return saved, result, nil
}
