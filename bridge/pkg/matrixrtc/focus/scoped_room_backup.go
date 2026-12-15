package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/backup"
)

// PutScopedMegolmBackupSession publishes at most one already encrypted key
// for an approved live room session and pinned backup version. This does
// not select a version, expose raw keys or permit a server-wide export.
// Callers must persist the exact encrypted request before using this lane.
func (p *DeviceProvisioning) PutScopedMegolmBackupSession(ctx context.Context, room, session, version string, encrypted json.RawMessage, current func() bool) error {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() || current == nil || !current() ||
		!validRoom(room) || len(room) > 512 || !validSegment(session) || len(session) > 128 ||
		!validSegment(version) || len(version) > 64 || version == "*" || session == "*" || len(encrypted) > 8192 {
		return ErrInitialKeyState
	}
	var request mautrix.ReqKeyBackupData
	var cipher backup.EncryptedSessionData[backup.MegolmSessionData]
	if strictjson.Decode(encrypted, &request, true) != nil || request.FirstMessageIndex < 0 ||
		request.ForwardedCount != 0 || !request.IsVerified ||
		strictjson.Decode(request.SessionData, &cipher, true) != nil || cipher.Ephemeral.PublicKey == nil ||
		len(cipher.Ciphertext) < 16 || len(cipher.Ciphertext) > 8192 || len(cipher.Ciphertext)%16 != 0 || len(cipher.MAC) != 8 {
		return ErrInitialKeyState
	}
	endpoint, e := url.Parse(p.a.endpoint("_matrix", "client", "v3", "room_keys", "keys", room, session))
	if e != nil {
		return ErrInitialKeyState
	}
	query := endpoint.Query()
	query.Set("version", version)
	endpoint.RawQuery = query.Encode()
	task, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	active := func() bool { return task.Err() == nil && p.live() && current() }
	body, e := p.a.requestIfCurrent(task, http.MethodPut, endpoint.String(), encrypted, true, 4096, "MatrixRTC authorized room backup", active)
	defer clear(body)
	if e != nil {
		return e
	}
	var reply struct {
		Count *int   `json:"count"`
		ETag  string `json:"etag"`
	}
	if !active() || strictjson.Decode(body, &reply, false) != nil || reply.Count == nil || *reply.Count < 0 ||
		reply.ETag == "" || len(reply.ETag) > 256 {
		return ErrInitialKeyState
	}
	return nil
}

// ReadScopedMegolmBackupSession fetches only the corresponding ciphertext.
// A not-found response can never acknowledge a previously attempted write.
func (p *DeviceProvisioning) ReadScopedMegolmBackupSession(ctx context.Context, room, session, version string, current func() bool) ([]byte, bool, error) {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() || current == nil || !current() ||
		!validRoom(room) || len(room) > 512 || !validSegment(session) || len(session) > 128 ||
		!validSegment(version) || len(version) > 64 || version == "*" || session == "*" {
		return nil, false, ErrInitialKeyState
	}
	target, e := url.Parse(p.a.endpoint("_matrix", "client", "v3", "room_keys", "keys", room, session))
	if e != nil {
		return nil, false, ErrInitialKeyState
	}
	query := target.Query()
	query.Set("version", version)
	target.RawQuery = query.Encode()
	task, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	active := func() bool { return task.Err() == nil && p.live() && current() }
	body, e := p.a.requestIfCurrent(task, http.MethodGet, target.String(), nil, true, 8192, "MatrixRTC backed-up room readback", active)
	if !active() {
		clear(body)
		return nil, false, ErrInitialKeyState
	}
	if e != nil {
		var failure *HTTPFailure
		if errors.As(e, &failure) && failure.Status == 404 && failure.MatrixCode == "M_NOT_FOUND" {
			return nil, true, nil
		}
		return nil, false, e
	}
	var response map[string]json.RawMessage
	if strictjson.Decode(body, &response, false) != nil || response == nil {
		clear(body)
		return nil, false, ErrInitialKeyState
	}
	return body, false, nil
}
