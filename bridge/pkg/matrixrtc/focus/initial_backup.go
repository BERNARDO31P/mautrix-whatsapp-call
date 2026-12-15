package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/backup"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

// ReadInitialBackupVersion is a same-device current-version read. Only
// a definite Matrix M_NOT_FOUND response denotes a missing backup.
func (p *DeviceProvisioning) ReadInitialBackupVersion(ctx context.Context) ([]byte, bool, error) {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() {
		return nil, false, ErrInitialKeyState
	}
	task, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	raw, err := p.a.requestIfCurrent(task, http.MethodGet, p.a.endpoint("_matrix", "client", "v3", "room_keys", "version"),
		nil, true, 32<<10, "MatrixRTC backup current version", p.live)
	if task.Err() != nil || !p.live() {
		clear(raw)
		return nil, false, ErrInitialKeyState
	}
	if err != nil {
		var failure *HTTPFailure
		if errors.As(err, &failure) && failure.Status == 404 && failure.MatrixCode == "M_NOT_FOUND" {
			return nil, true, nil
		}
		return nil, false, err
	}
	var data map[string]json.RawMessage
	if strictjson.Decode(raw, &data, false) != nil || data == nil {
		clear(raw)
		return nil, false, ErrInitialKeyState
	}
	return raw, false, nil
}

// CreateGuardedInitialBackup is the bounded non-resetting create operation.
// The caller must persist an immutable intent before using it. No API path
// here can delete or update an existing backup version.
func (p *DeviceProvisioning) CreateGuardedInitialBackup(ctx context.Context, master, recoveryPublic id.Ed25519, payload json.RawMessage) error {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() || len(payload) > 8192 || master == recoveryPublic ||
		!canonicalInitialField(master.String(), 32) || !canonicalInitialField(recoveryPublic.String(), 32) {
		return ErrInitialKeyState
	}
	var req mautrix.ReqRoomKeysVersionCreate[backup.MegolmAuthData]
	if strictjson.Decode(payload, &req, true) != nil || req.Algorithm != id.KeyBackupAlgorithmMegolmBackupV1 ||
		req.AuthData.PublicKey != recoveryPublic || len(req.AuthData.Signatures) != 1 || len(req.AuthData.Signatures[id.UserID(p.user)]) != 1 {
		return ErrInitialKeyState
	}
	trusted, e := signatures.VerifySignatureJSON(req.AuthData, id.UserID(p.user), master.String(), master)
	if e != nil || !trusted || p.VerifyInitialSoleDevice(ctx) != nil || p.VerifyNoInitialBackup(ctx) != nil {
		return ErrInitialKeyState
	}
	task, stop := context.WithTimeout(ctx, 8*time.Second)
	defer stop()
	raw, e := p.a.requestIfCurrent(task, http.MethodPost, p.a.endpoint("_matrix", "client", "v3", "room_keys", "version"),
		payload, true, 8192, "MatrixRTC first backup creation", p.live)
	defer clear(raw)
	var created mautrix.RespRoomKeysVersionCreate
	if e != nil {
		return e
	}
	if task.Err() != nil || !p.live() || strictjson.Decode(raw, &created, false) != nil || !validSegment(string(created.Version)) {
		return ErrInitialKeyState
	}
	return nil
}
