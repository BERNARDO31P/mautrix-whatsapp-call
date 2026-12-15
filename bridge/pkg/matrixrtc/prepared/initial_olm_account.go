package prepared

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

type InitialOlmKeyState uint8

const (
	InitialOlmKeysMissing InitialOlmKeyState = iota + 1
	InitialOlmKeysExact
)

func inspectInitialOlmKeys(who focus.DeviceInboxIdentity, raw []byte) (json.RawMessage, error) {
	var result struct {
		Devices map[string]map[string]json.RawMessage `json:"device_keys"`
		Failure json.RawMessage                       `json:"failures"`
	}
	if len(raw) > 512<<10 || strictjson.Decode(raw, &result, false) != nil || result.Devices == nil ||
		len(result.Devices) > 1 {
		return nil, ErrInitialKeyDraft
	}
	if result.Failure != nil {
		var failure map[string]json.RawMessage
		if strictjson.Decode(result.Failure, &failure, false) != nil || failure == nil || len(failure) != 0 {
			return nil, ErrInitialKeyDraft
		}
	}
	for u, list := range result.Devices {
		if u != who.User || list == nil || len(list) > 1 {
			return nil, ErrInitialKeyDraft
		}
		for device, key := range list {
			if device != who.Device || len(key) == 0 || key[0] != '{' {
				return nil, ErrInitialKeyDraft
			}
			return key, nil
		}
	}
	return nil, nil
}

// InspectInitialOlmKeys confirms the exact durable local device key or
// definitive absence. It does not make statements about cross-signing roots.
func InspectInitialOlmKeys(who focus.DeviceInboxIdentity, pin Pin, raw []byte) (InitialOlmKeyState, error) {
	if pin.User != who.User || pin.Device != who.Device || pin.Signing == ([32]byte{}) || pin.Identity == ([32]byte{}) {
		return 0, ErrInitialKeyDraft
	}
	key, err := inspectInitialOlmKeys(who, raw)
	if err != nil {
		return 0, err
	}
	if key == nil {
		return InitialOlmKeysMissing, nil
	}
	var doc struct {
		User       string            `json:"user_id"`
		Device     string            `json:"device_id"`
		Keys       map[string]string `json:"keys"`
		Algorithms []id.Algorithm    `json:"algorithms"`
	}
	enc := base64.RawStdEncoding
	signing := enc.EncodeToString(pin.Signing[:])
	if strictjson.Decode(key, &doc, false) != nil || doc.User != who.User || doc.Device != who.Device ||
		len(doc.Keys) != 2 || doc.Keys["ed25519:"+who.Device] != signing || doc.Keys["curve25519:"+who.Device] != enc.EncodeToString(pin.Identity[:]) ||
		len(doc.Algorithms) != 2 || !slices.Contains(doc.Algorithms, id.AlgorithmOlmV1) || !slices.Contains(doc.Algorithms, id.AlgorithmMegolmV1) {
		return 0, ErrInitialKeyDraft
	}
	ok, err := signatures.VerifySignatureJSON(key, id.UserID(who.User), who.Device, id.Ed25519(signing))
	if err != nil || !ok {
		return 0, ErrInitialKeyDraft
	}
	return InitialOlmKeysExact, nil
}

func (c DedicatedGoEnrollment) initialValid(ctx context.Context, lane *focus.DeviceProvisioning, draft InitialKeyDraft) bool {
	enc := base64.RawStdEncoding
	return lane != nil && c.InitialOnly && c.valid(ctx) && draft.Validate(lane.Identity()) == nil &&
		c.User == lane.Identity().User && c.Device == lane.Identity().Device &&
		draft.Public[initialKeyTypes[0]] == enc.EncodeToString(c.ApprovedMaster[:])
}

// PrepareInitialOlmAccount creates a durable device key and its public
// document or loads the exact existing local key. It never uploads keys.
func (c DedicatedGoEnrollment) PrepareInitialOlmAccount(ctx context.Context, lane *focus.DeviceProvisioning, draft InitialKeyDraft, snapshot []byte) (Pin, []byte, error) {
	if !c.initialValid(ctx, lane, draft) {
		return Pin{}, nil, ErrInitialKeyDraft
	}
	c.Owner.Lock()
	defer c.Owner.Unlock()
	remote, err := inspectInitialOlmKeys(lane.Identity(), snapshot)
	if err != nil {
		return Pin{}, nil, err
	}
	pin, doc, err := c.prepareAccount(ctx, lane.Identity(), remote != nil)
	if err != nil {
		return Pin{}, nil, err
	}
	if _, err = InspectInitialOlmKeys(lane.Identity(), pin, snapshot); err != nil {
		return Pin{}, nil, err
	}
	return pin, doc, nil
}

// InitialOlmSigningDocuments signs the root only with the same persisted
// key whose public document is now visible on the homeserver.
func (c DedicatedGoEnrollment) InitialOlmSigningDocuments(ctx context.Context, lane *focus.DeviceProvisioning, draft InitialKeyDraft, pin Pin, snapshot []byte) (mautrix.UploadCrossSigningKeysReq[any], error) {
	var none mautrix.UploadCrossSigningKeysReq[any]
	if !c.initialValid(ctx, lane, draft) {
		return none, ErrInitialKeyDraft
	}
	state, err := InspectInitialOlmKeys(lane.Identity(), pin, snapshot)
	if err != nil || state != InitialOlmKeysExact {
		return none, ErrInitialKeyDraft
	}
	c.Owner.Lock()
	defer c.Owner.Unlock()
	if err = c.markPublicKeys(ctx, pin); err != nil {
		return none, err
	}
	account, err := c.store().GetAccount(ctx)
	if err != nil || !sameAccount(account, pin) || !c.active(ctx) {
		return none, ErrInitialKeyDraft
	}
	return draft.InitialSigningDocuments(lane.Identity(), pin, func(doc mautrix.CrossSigningKeys) (string, error) { return account.SignJSON(doc) })
}
