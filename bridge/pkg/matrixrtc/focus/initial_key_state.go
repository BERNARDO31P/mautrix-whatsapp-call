package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

var ErrInitialKeyState = errors.New("initial ghost key state is existing, ambiguous, or no longer current")

// CheckInitialKeyState is a read-only gate for first-time provisioning of an
// exclusively controlled ghost. It requires one exact authenticated device,
// no published device or cross-signing keys, no default secret storage or
// known recovery documents, and no active key backup. It cannot prove there
// are no arbitrary non-default SSSS metadata events. It is not a transaction,
// a durable freshness proof, or permission to write/reset any key. Future
// initialization must separately enforce exclusive ownership and resumability.
func (p *DeviceProvisioning) CheckInitialKeyState(ctx context.Context) error {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() {
		return ErrInitialKeyState
	}
	task, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	current := func() bool { return task.Err() == nil && p.live() }
	if err := p.a.VerifySession(task, p.a.homeserver.base.String(), p.a.homeserver.token, p.user, p.device); err != nil || !current() {
		return ErrInitialKeyState
	}
	read := func(method string, body any, max int, path ...string) ([]byte, error) {
		request, cancel := context.WithTimeout(task, 4*time.Second)
		defer cancel()
		b, e := p.a.requestIfCurrent(request, method, p.a.endpoint(append([]string{"_matrix", "client", "v3"}, path...)...), body, true, max, "MatrixRTC initial key state", current)
		if request.Err() != nil || !current() {
			return nil, ErrInitialKeyState
		}
		return b, e
	}
	exactDevice := func() bool {
		raw, e := read(http.MethodGet, nil, 32<<10, "devices")
		defer clear(raw)
		var result struct {
			Devices []struct {
				ID string `json:"device_id"`
			} `json:"devices"`
		}
		return e == nil && strictjson.Decode(raw, &result, false) == nil &&
			len(result.Devices) == 1 && result.Devices[0].ID == p.device
	}
	noKeys := func() bool {
		req := struct {
			Keys    map[string][]string `json:"device_keys"`
			Timeout uint64              `json:"timeout"`
		}{map[string][]string{p.user: {}}, 3000}
		raw, e := read(http.MethodPost, req, 64<<10, "keys", "query")
		defer clear(raw)
		var result struct {
			Devices map[string]map[string]json.RawMessage `json:"device_keys"`
			Failed  json.RawMessage                       `json:"failures"`
			Master  json.RawMessage                       `json:"master_keys"`
			Self    json.RawMessage                       `json:"self_signing_keys"`
			User    json.RawMessage                       `json:"user_signing_keys"`
		}
		if e != nil || strictjson.Decode(raw, &result, false) != nil || result.Devices == nil {
			return false
		}
		for user, devices := range result.Devices {
			if user != p.user || devices == nil || len(devices) != 0 {
				return false
			}
		}
		for _, raw := range []json.RawMessage{result.Failed, result.Master, result.Self, result.User} {
			if raw == nil {
				continue
			}
			var keys map[string]json.RawMessage
			if strictjson.Decode(raw, &keys, false) != nil || keys == nil || len(keys) != 0 {
				return false
			}
		}
		return current()
	}
	absent := func(path ...string) bool {
		raw, e := read(http.MethodGet, nil, 32<<10, path...)
		defer clear(raw)
		var rejected *HTTPFailure
		return errors.As(e, &rejected) && rejected.Status == http.StatusNotFound &&
			rejected.MatrixCode == "M_NOT_FOUND" && current()
	}
	accountMissing := func(kind string) bool { return absent("user", p.user, "account_data", kind) }
	if !exactDevice() || !noKeys() {
		return ErrInitialKeyState
	}
	for _, kind := range []string{defaultSSSS, "m.cross_signing.master", selfSSSS, "m.cross_signing.user_signing", "m.megolm_backup.v1"} {
		if !accountMissing(kind) {
			return ErrInitialKeyState
		}
	}
	// Repeat key/device checks and the storage selector so observations late
	// in the operation cannot bless an early snapshot after a change.
	if !absent("room_keys", "version") || !noKeys() || !exactDevice() || !accountMissing(defaultSSSS) || !current() {
		return ErrInitialKeyState
	}
	return nil
}

// InitialRecoveryDocument describes the bounded account-data items involved
// in one new ghost bootstrap. It cannot select arbitrary account data.
type InitialRecoveryDocument uint8

const (
	InitialStorageMetadata InitialRecoveryDocument = iota + 1
	InitialMasterSecret
	InitialSelfSigningSecret
	InitialUserSigningSecret
	InitialDefaultStorageKey
	InitialBackupSecret
	InitialBackupEnabled
	InitialBackupCompatibility
)

func initialRecoveryEvent(kind InitialRecoveryDocument, keyID string) (string, bool) {
	if kind == InitialStorageMetadata {
		return metaSSSS + keyID, validSecretStorageKey(keyID)
	}
	if keyID != "" {
		return "", false
	}
	switch kind {
	case InitialMasterSecret:
		return "m.cross_signing.master", true
	case InitialSelfSigningSecret:
		return selfSSSS, true
	case InitialUserSigningSecret:
		return "m.cross_signing.user_signing", true
	case InitialDefaultStorageKey:
		return defaultSSSS, true
	case InitialBackupSecret:
		return "m.megolm_backup.v1", true
	case InitialBackupEnabled:
		return "m.key_backup", true
	case InitialBackupCompatibility:
		return "m.org.matrix.custom.backup_disabled", true
	default:
		return "", false
	}
}

// ReadInitialRecoveryDocument performs one exact-device bootstrap
// read. A successful response is present, even if it contains an empty
// object. Absent is returned only for a valid Matrix not-found response;
// transport errors, redirects, malformed bodies, and revocation fail closed.
func (p *DeviceProvisioning) ReadInitialRecoveryDocument(ctx context.Context, kind InitialRecoveryDocument, keyID string) (raw []byte, absent bool, err error) {
	ev, ok := initialRecoveryEvent(kind, keyID)
	if !ok || p == nil || ctx == nil || ctx.Err() != nil || !p.live() {
		return nil, false, ErrInitialKeyState
	}
	task, stop := context.WithTimeout(ctx, 4*time.Second)
	defer stop()
	raw, err = p.a.requestIfCurrent(task, http.MethodGet,
		p.a.endpoint("_matrix", "client", "v3", "user", p.user, "account_data", ev), nil, true, 16<<10, "MatrixRTC scoped bootstrap recovery data", p.live)
	if task.Err() != nil || !p.live() {
		clear(raw)
		return nil, false, ErrInitialKeyState
	}
	if err != nil {
		var failure *HTTPFailure
		if errors.As(err, &failure) && failure.Status == http.StatusNotFound && failure.MatrixCode == "M_NOT_FOUND" {
			return nil, true, nil
		}
		return nil, false, err
	}
	var doc map[string]json.RawMessage
	if strictjson.Decode(raw, &doc, false) != nil || doc == nil {
		clear(raw)
		return nil, false, ErrInitialKeyState
	}
	return raw, false, nil
}

// VerifyInitialSoleDevice rechecks the authenticated login and the exact
// server-side device list. This is a guard against competing registrations,
// not an exclusive lock on account data.
func (p *DeviceProvisioning) VerifyInitialSoleDevice(ctx context.Context) error {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() {
		return ErrInitialKeyState
	}
	task, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	if p.a.VerifySession(task, p.a.homeserver.base.String(), p.a.homeserver.token, p.user, p.device) != nil || !p.live() {
		return ErrInitialKeyState
	}
	raw, err := p.a.requestIfCurrent(task, http.MethodGet, p.a.endpoint("_matrix", "client", "v3", "devices"), nil, true, 32<<10, "MatrixRTC bootstrap device scope", p.live)
	defer clear(raw)
	var result struct {
		Devices []struct {
			ID string `json:"device_id"`
		} `json:"devices"`
	}
	if err != nil || task.Err() != nil || !p.live() || strictjson.Decode(raw, &result, false) != nil ||
		len(result.Devices) != 1 || result.Devices[0].ID != p.device {
		return ErrInitialKeyState
	}
	return nil
}

// VerifyNoInitialBackup refuses both an existing backup version and an
// orphaned recovery secret. It does not create or change key backups.
func (p *DeviceProvisioning) VerifyNoInitialBackup(ctx context.Context) error {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() {
		return ErrInitialKeyState
	}
	task, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	for _, endpoint := range []string{
		p.a.endpoint("_matrix", "client", "v3", "room_keys", "version"),
		p.a.endpoint("_matrix", "client", "v3", "user", p.user, "account_data", "m.megolm_backup.v1"),
		p.a.endpoint("_matrix", "client", "v3", "user", p.user, "account_data", "m.key_backup"),
		p.a.endpoint("_matrix", "client", "v3", "user", p.user, "account_data", "m.org.matrix.custom.backup_disabled"),
	} {
		raw, e := p.a.requestIfCurrent(task, http.MethodGet, endpoint, nil, true, 16<<10, "MatrixRTC bootstrap backup check", p.live)
		clear(raw)
		var failure *HTTPFailure
		if !errors.As(e, &failure) || failure.Status != http.StatusNotFound || failure.MatrixCode != "M_NOT_FOUND" ||
			task.Err() != nil || !p.live() {
			return ErrInitialKeyState
		}
	}
	return nil
}

// VerifyNoInitialSigningRoots requires a usable key-query response and no
// cross-signing keys for the authenticated local ghost. A partial or foreign
// root, query failure or malformed object is not an empty bootstrap state.
func (p *DeviceProvisioning) VerifyNoInitialSigningRoots(ctx context.Context) error {
	if p == nil || ctx == nil || ctx.Err() != nil || !p.live() {
		return ErrInitialKeyState
	}
	raw, err := p.OwnKeys(ctx)
	defer clear(raw)
	if err != nil || validateNoInitialSigningRoots(raw, p.user, p.device) != nil || ctx.Err() != nil || !p.live() {
		return ErrInitialKeyState
	}
	return nil
}

func validateNoInitialSigningRoots(raw []byte, user, device string) error {
	var result struct {
		Devices map[string]map[string]json.RawMessage `json:"device_keys"`
		Failed  json.RawMessage                       `json:"failures"`
		Master  json.RawMessage                       `json:"master_keys"`
		Self    json.RawMessage                       `json:"self_signing_keys"`
		User    json.RawMessage                       `json:"user_signing_keys"`
	}
	if strictjson.Decode(raw, &result, false) != nil || result.Devices == nil {
		return ErrInitialKeyState
	}
	for u, entry := range result.Devices {
		if u != user || entry == nil {
			return ErrInitialKeyState
		}
		for d, document := range entry {
			if d != device || len(document) == 0 || document[0] != '{' {
				return ErrInitialKeyState
			}
		}
	}
	for _, raw := range []json.RawMessage{result.Failed, result.Master, result.Self, result.User} {
		if raw == nil {
			continue
		}
		var keys map[string]json.RawMessage
		if strictjson.Decode(raw, &keys, false) != nil || keys == nil || len(keys) != 0 {
			return ErrInitialKeyState
		}
	}
	return nil
}

// InitialSigningRootsAbsentSnapshot ties an absence conclusion to the same
// query used for the device comparison; it cannot combine an old device
// snapshot with a later incompatible public-key response.
func (p *DeviceProvisioning) InitialSigningRootsAbsentSnapshot(raw []byte) bool {
	return p != nil && p.live() && validateNoInitialSigningRoots(raw, p.user, p.device) == nil
}
