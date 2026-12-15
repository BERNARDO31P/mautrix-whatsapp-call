// Package trust checks a fresh Matrix device-key response against a separately
// validated local trust store. A response received from the homeserver can
// never provision, approve, or silently change the verification pin.
package trust

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

var ErrUntrusted = errors.New("fresh Matrix device keys do not match validated RTC identity")

type Query interface {
	QueryDeviceKeys(context.Context, string) ([]byte, error)
}

// ValidatedDevice represents the host crypto store's independent decision.
// SignedDevice is the original signed device JSON, not synthesized from two raw keys.
type ValidatedDevice struct {
	User, Device                                      string
	SignedDevice                                      json.RawMessage
	MasterKey                                         string
	DirectlyVerified, OwnerCrossSigned                bool
	Deleted, Blocked, NeedsApproval, VerificationLost bool
}

type Store interface {
	ReadValidatedDevice(context.Context, string, string) (ValidatedDevice, error)
}

type Result struct {
	Proof     admission.DeviceProof
	MasterKey string
}

func (r Result) Same(now Result) bool { return r == now }

func Refresh(ctx context.Context, query Query, store Store, user, device string) (Result, error) {
	if user == "" || device == "" || query == nil || store == nil {
		return Result{}, ErrUntrusted
	}
	if ctx.Err() != nil {
		return Result{}, ctx.Err()
	}
	response, err := query.QueryDeviceKeys(ctx, user)
	if err != nil {
		return Result{}, err
	}
	saved, err := store.ReadValidatedDevice(ctx, user, device)
	if err != nil {
		return Result{}, err
	}
	if ctx.Err() != nil {
		return Result{}, ctx.Err()
	}
	if saved.User != user || saved.Device != device {
		return Result{}, ErrUntrusted
	}
	return Check(saved, response)
}

type queryResponse struct {
	Failures    map[string]json.RawMessage            `json:"failures"`
	Devices     map[string]map[string]json.RawMessage `json:"device_keys"`
	Masters     map[string]json.RawMessage            `json:"master_keys"`
	SelfSigning map[string]json.RawMessage            `json:"self_signing_keys"`
}

type deviceKeys struct {
	User   string            `json:"user_id"`
	Device string            `json:"device_id"`
	Keys   map[string]string `json:"keys"`
}

type crossKey struct {
	User  string            `json:"user_id"`
	Usage []string          `json:"usage"`
	Keys  map[string]string `json:"keys"`
}

// Check validates only the supplied independently authorized verification
// state. Production must retain room identity approval, revocation monitoring
// and revalidate this proof after a reconnect or a bounded device refresh.
func Check(saved ValidatedDevice, response []byte) (Result, error) {
	if len(response) > 512*1024 {
		return Result{}, ErrUntrusted
	}
	var fresh queryResponse
	if strictjson.Decode(response, &fresh, false) != nil || len(fresh.Failures) != 0 {
		return Result{}, ErrUntrusted
	}
	return checkDevice(saved, fresh)
}

// CheckBatch applies the same signature and master checks to every exact
// approved member of one query. A missing or stale member aborts all results.
func CheckBatch(saved []ValidatedDevice, response []byte) (map[string]Result, error) {
	if len(saved) == 0 || len(saved) > 33 || len(response) > 1024*1024 {
		return nil, ErrUntrusted
	}
	var fresh queryResponse
	if strictjson.Decode(response, &fresh, false) != nil || len(fresh.Failures) != 0 {
		return nil, ErrUntrusted
	}
	out := make(map[string]Result, len(saved))
	for _, record := range saved {
		if _, ok := out[record.User]; ok {
			return nil, ErrUntrusted
		}
		r, e := checkDevice(record, fresh)
		if e != nil {
			return nil, e
		}
		out[record.User] = r
	}
	return out, nil
}

func checkDevice(saved ValidatedDevice, fresh queryResponse) (Result, error) {
	if saved.User == "" || saved.Device == "" || saved.Deleted || saved.Blocked || saved.NeedsApproval || saved.VerificationLost ||
		!saved.DirectlyVerified && !saved.OwnerCrossSigned {
		return Result{}, ErrUntrusted
	}
	observed := fresh.Devices[saved.User][saved.Device]
	if !sameSignedDevice(observed, saved.SignedDevice) {
		return Result{}, ErrUntrusted
	}
	var actual deviceKeys
	if strictjson.Decode(observed, &actual, false) != nil || actual.User != saved.User || actual.Device != saved.Device {
		return Result{}, ErrUntrusted
	}
	signingString := actual.Keys["ed25519:"+saved.Device]
	signing, ok := publicKey(signingString)
	if !ok || !verify(observed, saved.User, saved.Device, signingString) {
		return Result{}, ErrUntrusted
	}
	identity, ok := publicKey(actual.Keys["curve25519:"+saved.Device])
	if !ok {
		return Result{}, ErrUntrusted
	}
	masterBody, hasMaster := fresh.Masters[saved.User]
	master := ""
	if hasMaster {
		var ok bool
		master, ok = crossKeyID(masterBody, saved.User, "master")
		if !ok {
			return Result{}, ErrUntrusted
		}
	}
	if master != saved.MasterKey {
		return Result{}, ErrUntrusted
	}
	if saved.OwnerCrossSigned {
		raw := fresh.SelfSigning[saved.User]
		self, ok := crossKeyID(raw, saved.User, "self_signing")
		if master == "" || !ok || !verify(raw, saved.User, master, master) || !verify(observed, saved.User, self, self) {
			return Result{}, ErrUntrusted
		}
	}
	return Result{Proof: admission.DeviceProof{User: saved.User, Device: saved.Device, SigningKey: signing, IdentityKey: identity, Confirmed: true}, MasterKey: master}, nil
}

func canonicalSignedDevice(raw []byte) ([]byte, error) {
	var object map[string]json.RawMessage
	if strictjson.Decode(raw, &object, false) != nil || object == nil {
		return nil, ErrUntrusted
	}
	// Keep signatures: a changed self-signature has to be validated and
	// committed by the store, not accepted as merely another display name.
	delete(object, "unsigned")
	result, err := canonicaljson.Marshal(object)
	if err != nil {
		return nil, ErrUntrusted
	}
	return result, nil
}

func sameSignedDevice(fresh, stored []byte) bool {
	a, e1 := canonicalSignedDevice(fresh)
	b, e2 := canonicalSignedDevice(stored)
	return e1 == nil && e2 == nil && bytes.Equal(a, b)
}

func crossKeyID(raw []byte, user, usage string) (string, bool) {
	var key crossKey
	if strictjson.Decode(raw, &key, false) != nil || key.User != user || len(key.Usage) != 1 || key.Usage[0] != usage || len(key.Keys) != 1 {
		return "", false
	}
	for k, v := range key.Keys {
		if _, ok := publicKey(v); ok && k == "ed25519:"+v {
			return v, true
		}
	}
	return "", false
}

func publicKey(value string) ([32]byte, bool) {
	var out [32]byte
	raw, err := base64.RawStdEncoding.Strict().DecodeString(value)
	if err != nil || len(raw) != len(out) || base64.RawStdEncoding.EncodeToString(raw) != value {
		return out, false
	}
	copy(out[:], raw)
	return out, out != ([32]byte{})
}

func verify(raw json.RawMessage, user, signer, key string) bool {
	ok, err := signatures.VerifySignatureJSON(raw, id.UserID(user), signer, id.Ed25519(key))
	return err == nil && ok
}

// CheckOwnerSignedWithPinnedMaster validates a currently visible, specifically
// named device against an independently approved account master. It is used
// before issuing a replacement device, not as permission to update a stored
// device pin or to adopt a server-supplied master.
func CheckOwnerSignedWithPinnedMaster(response []byte, user, device, master string) (Result, error) {
	_, result, e := RecordOwnerSignedWithPinnedMaster(response, user, device, master)
	return result, e
}

// RecordOwnerSignedWithPinnedMaster materializes a public trust record only
// after signature verification using an independently supplied root.
func RecordOwnerSignedWithPinnedMaster(response []byte, user, device, master string) (ValidatedDevice, Result, error) {
	if _, ok := publicKey(master); !ok || user == "" || device == "" || len(response) == 0 || len(response) > 1024*1024 {
		return ValidatedDevice{}, Result{}, ErrUntrusted
	}
	var fresh queryResponse
	if strictjson.Decode(response, &fresh, false) != nil || len(fresh.Failures) != 0 {
		return ValidatedDevice{}, Result{}, ErrUntrusted
	}
	signed := fresh.Devices[user][device]
	if len(signed) == 0 || len(signed) > 16<<10 {
		return ValidatedDevice{}, Result{}, ErrUntrusted
	}
	record := ValidatedDevice{User: user, Device: device, SignedDevice: bytes.Clone(signed), MasterKey: master, OwnerCrossSigned: true}
	r, e := checkDevice(record, fresh)
	if e != nil {
		return ValidatedDevice{}, Result{}, e
	}
	return record, r, nil
}
