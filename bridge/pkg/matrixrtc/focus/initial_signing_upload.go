package focus

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

type InitialSigningBinding struct {
	DeviceSigning, Master, SelfSigning, UserSigning id.Ed25519
	DeviceIdentity                                  id.Curve25519
}

// UploadGuardedInitialSigningKeys is the exact first-root upload, called only
// with a durable per-ghost intent under an exclusive local ownership lease.
// It never sends an auth payload, resets public roots, follows a UIA prompt,
// escalates to an appservice token, or retries a rejected request.
func (p *DeviceProvisioning) UploadGuardedInitialSigningKeys(ctx context.Context, bind InitialSigningBinding, payload json.RawMessage) error {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() || len(payload) == 0 || len(payload) > 32<<10 {
		return ErrInitialKeyState
	}
	var doc struct {
		Master json.RawMessage `json:"master_key"`
		Self   json.RawMessage `json:"self_signing_key"`
		User   json.RawMessage `json:"user_signing_key"`
	}
	if strictjson.Decode(payload, &doc, true) != nil {
		return ErrInitialKeyState
	}
	if !canonicalInitialField(bind.DeviceIdentity.String(), 32) {
		return ErrInitialKeyState
	}
	keys := []id.Ed25519{bind.DeviceSigning, bind.Master, bind.SelfSigning, bind.UserSigning}
	seen := make(map[id.Ed25519]bool, len(keys))
	for _, key := range keys {
		if !canonicalInitialField(key.String(), 32) || seen[key] {
			return ErrInitialKeyState
		}
		seen[key] = true
	}
	user := id.UserID(p.user)
	for _, d := range []struct {
		data     json.RawMessage
		usage    id.CrossSigningUsage
		key      id.Ed25519
		signerID string
		signer   id.Ed25519
	}{
		{doc.Master, id.XSUsageMaster, bind.Master, p.device, bind.DeviceSigning},
		{doc.Self, id.XSUsageSelfSigning, bind.SelfSigning, bind.Master.String(), bind.Master},
		{doc.User, id.XSUsageUserSigning, bind.UserSigning, bind.Master.String(), bind.Master},
	} {
		var parsed mautrix.CrossSigningKeys
		if len(d.data) > 8192 || strictjson.Decode(d.data, &parsed, true) != nil || parsed.UserID != user ||
			len(parsed.Usage) != 1 || parsed.Usage[0] != d.usage || len(parsed.Keys) != 1 ||
			parsed.Keys[id.NewKeyID(id.KeyAlgorithmEd25519, d.key.String())] != d.key ||
			len(parsed.Signatures) != 1 || len(parsed.Signatures[user]) != 1 {
			return ErrInitialKeyState
		}
		ok, err := signatures.VerifySignatureJSON(d.data, user, d.signerID, d.signer)
		if err != nil || !ok {
			return ErrInitialKeyState
		}
	}
	task, stop := context.WithTimeout(ctx, 12*time.Second)
	defer stop()
	if p.VerifyInitialSoleDevice(task) != nil || p.VerifyNoInitialBackup(task) != nil {
		return ErrInitialKeyState
	}
	remote, err := p.OwnKeys(task)
	defer clear(remote)
	if err != nil || validateNoInitialSigningRoots(remote, p.user, p.device) != nil {
		return ErrInitialKeyState
	}
	var query struct {
		Devices map[string]map[string]json.RawMessage `json:"device_keys"`
	}
	var own struct {
		User   id.UserID         `json:"user_id"`
		Device string            `json:"device_id"`
		Keys   map[string]string `json:"keys"`
	}
	if strictjson.Decode(remote, &query, false) != nil {
		return ErrInitialKeyState
	}
	ownRaw := query.Devices[p.user][p.device]
	if strictjson.Decode(ownRaw, &own, false) != nil || own.User != user || own.Device != p.device ||
		len(own.Keys) != 2 || own.Keys["ed25519:"+p.device] != bind.DeviceSigning.String() ||
		own.Keys["curve25519:"+p.device] != bind.DeviceIdentity.String() {
		return ErrInitialKeyState
	}
	ok, err := signatures.VerifySignatureJSON(ownRaw, user, p.device, bind.DeviceSigning)
	if err != nil || !ok || !p.live() {
		return ErrInitialKeyState
	}
	ack, err := p.a.requestIfCurrent(task, http.MethodPost, p.a.endpoint("_matrix", "client", "v3", "keys", "device_signing", "upload"),
		payload, true, 8192, "MatrixRTC initial signing key upload", p.live)
	defer clear(ack)
	if err != nil {
		return err
	}
	var result map[string]json.RawMessage
	if task.Err() != nil || !p.live() || strictjson.Decode(ack, &result, false) != nil || result == nil {
		return ErrInitialKeyState
	}
	return nil
}
