package focus

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto/ssss"
)

func canonicalInitialField(value string, length int) bool {
	decoded, err := base64.RawStdEncoding.Strict().DecodeString(value)
	defer clear(decoded)
	return err == nil && len(decoded) == length && base64.RawStdEncoding.EncodeToString(decoded) == value
}

// WriteGuardedInitialRecoveryDocument is the narrow send operation for one
// fresh ghost bootstrap write. Call only after a durable one-shot intent and
// fresh, definitive absence have been established under the exclusive
// provisioning lease. Matrix does not offer compare-and-set on these events.
func (p *DeviceProvisioning) WriteGuardedInitialRecoveryDocument(ctx context.Context, kind InitialRecoveryDocument, keyID string, payload json.RawMessage) error {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() ||
		!canonicalInitialField(keyID, 24) || len(payload) == 0 || len(payload) > 4096 {
		return ErrInitialKeyState
	}
	pathKey := ""
	switch kind {
	case InitialStorageMetadata:
		pathKey = keyID
		var doc struct {
			Algorithm string `json:"algorithm"`
			IV        string `json:"iv"`
			MAC       string `json:"mac"`
		}
		if strictjson.Decode(payload, &doc, true) != nil || doc.Algorithm != string(ssss.AlgorithmAESHMACSHA2) ||
			!canonicalInitialField(doc.IV, 16) || !canonicalInitialField(doc.MAC, 32) {
			return ErrInitialKeyState
		}
	case InitialMasterSecret, InitialSelfSigningSecret, InitialUserSigningSecret, InitialBackupSecret:
		var doc struct {
			Encrypted map[string]ssss.EncryptedKeyData `json:"encrypted"`
		}
		if strictjson.Decode(payload, &doc, true) != nil || len(doc.Encrypted) != 1 {
			return ErrInitialKeyState
		}
		record := doc.Encrypted[keyID]
		if !canonicalInitialField(record.IV, 16) || !canonicalInitialField(record.MAC, 32) ||
			!canonicalInitialField(record.Ciphertext, base64.RawStdEncoding.EncodedLen(32)) {
			return ErrInitialKeyState
		}
	case InitialDefaultStorageKey:
		var doc struct {
			Key string `json:"key"`
		}
		if strictjson.Decode(payload, &doc, true) != nil || doc.Key != keyID {
			return ErrInitialKeyState
		}
	case InitialBackupEnabled, InitialBackupCompatibility:
		var doc map[string]bool
		if strictjson.Decode(payload, &doc, true) != nil || len(doc) != 1 {
			return ErrInitialKeyState
		}
		switch kind {
		case InitialBackupEnabled:
			if !doc["enabled"] {
				return ErrInitialKeyState
			}
		case InitialBackupCompatibility:
			if disabled, ok := doc["disabled"]; !ok || disabled {
				return ErrInitialKeyState
			}
		}
	default:
		return ErrInitialKeyState
	}
	ev, ok := initialRecoveryEvent(kind, pathKey)
	if !ok {
		return ErrInitialKeyState
	}
	task, stop := context.WithTimeout(ctx, 4*time.Second)
	defer stop()
	out, err := p.a.requestIfCurrent(task, http.MethodPut,
		p.a.endpoint("_matrix", "client", "v3", "user", p.user, "account_data", ev),
		payload, true, 4096, "MatrixRTC initial recovery upload", p.live)
	defer clear(out)
	if task.Err() != nil || !p.live() {
		return ErrInitialKeyState
	}
	if err != nil {
		return err
	}
	var ack map[string]json.RawMessage
	if strictjson.Decode(out, &ack, false) != nil || ack == nil {
		return ErrInitialKeyState
	}
	return nil
}
