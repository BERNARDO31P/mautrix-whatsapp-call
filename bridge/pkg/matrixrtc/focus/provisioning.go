package focus

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

var ErrProvisioningScope = errors.New("MatrixRTC provisioning request is outside the verified device scope")

type DeviceProvisioning struct {
	a            *Authorization
	user, device string
	live         func() bool
}

// OpenDeviceProvisioning selects the dedicated session using whoami, never
// accepting a user-only token or delegating provisioning to the call loop.
func (a *Authorization) OpenDeviceProvisioning(ctx context.Context, user, device string, live func() bool) (*DeviceProvisioning, error) {
	if a == nil || ctx == nil || ctx.Err() != nil || live == nil || !live() {
		return nil, ErrProvisioningScope
	}
	if e := a.VerifySession(ctx, a.homeserver.base.String(), a.homeserver.token, user, device); e != nil {
		return nil, e
	}
	if !live() {
		return nil, ErrProvisioningScope
	}
	return &DeviceProvisioning{a, user, device, live}, nil
}

func (p *DeviceProvisioning) OwnKeys(ctx context.Context) ([]byte, error) {
	if p == nil || !p.live() {
		return nil, ErrProvisioningScope
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req := struct {
		Keys    map[string][]string `json:"device_keys"`
		Timeout uint64              `json:"timeout"`
	}{map[string][]string{p.user: {p.device}}, 4000}
	return p.a.requestIfCurrent(ctx, http.MethodPost, p.a.endpoint("_matrix", "client", "v3", "keys", "query"), req, true, 512<<10, "MatrixRTC own key query", p.live)
}

const (
	defaultSSSS = "m.secret_storage.default_key"
	metaSSSS    = "m.secret_storage.key."
	selfSSSS    = "m.cross_signing.self_signing"
)

func validSecretStorageKey(key string) bool {
	return key != "" && len(key) <= 128 && strings.IndexFunc(key, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '+' || r == '=' || r == '/')
	}) < 0 // base64 characters only; endpoint escapes this as one segment
}

// RecoveryDocuments reads only own existing SSSS selector, metadata and the
// self-signing secret. It cannot recover, replace, or reset account data.
func (p *DeviceProvisioning) RecoveryDocuments(ctx context.Context) (keyID string, metadata, secret []byte, err error) {
	if p == nil || !p.live() {
		return "", nil, nil, ErrProvisioningScope
	}
	read := func(kind string) ([]byte, error) {
		return p.a.requestIfCurrent(ctx, http.MethodGet, p.a.endpoint("_matrix", "client", "v3", "user", p.user, "account_data", kind), nil, true, 16<<10, "MatrixRTC existing recovery account data", p.live)
	}
	data, e := read(defaultSSSS)
	if e != nil {
		return "", nil, nil, e
	}
	var x struct {
		Key string `json:"key"`
	}
	if strictjson.Decode(data, &x, false) != nil || !validSecretStorageKey(x.Key) {
		return "", nil, nil, ErrProvisioningScope
	}
	m, e := read(metaSSSS + x.Key)
	if e != nil {
		return "", nil, nil, e
	}
	s, e := read(selfSSSS)
	if e != nil {
		return "", nil, nil, e
	}
	return x.Key, m, s, nil
}

// UploadOwnDeviceSignature sends only a single valid self-signing signature
// over the exact already-verified own-device document. No reset API exists
// on this lane; the caller must independently confirm the signer/root pin.
func (p *DeviceProvisioning) UploadOwnDeviceSignature(ctx context.Context, signer string, payload map[string]map[string]json.RawMessage) error {
	if p == nil || !p.live() || len(signer) != 43 || len(payload) != 1 || len(payload[p.user]) != 1 {
		return ErrProvisioningScope
	}
	b := payload[p.user][p.device]
	var doc struct {
		User       string                       `json:"user_id"`
		Device     string                       `json:"device_id"`
		Algorithms []id.Algorithm               `json:"algorithms"`
		Keys       map[string]string            `json:"keys"`
		Signatures map[string]map[string]string `json:"signatures"`
	}
	if len(b) > 16<<10 || strictjson.Decode(b, &doc, true) != nil || doc.User != p.user || doc.Device != p.device ||
		len(doc.Keys) != 2 || len(doc.Algorithms) != 2 || len(doc.Signatures) != 1 || len(doc.Signatures[p.user]) != 1 {
		return ErrProvisioningScope
	}
	valid, e := signatures.VerifySignatureJSON(b, id.UserID(p.user), signer, id.Ed25519(signer))
	if e != nil || !valid {
		return ErrProvisioningScope
	}
	raw, e := p.a.requestIfCurrent(ctx, http.MethodPost, p.a.endpoint("_matrix", "client", "v3", "keys", "signatures", "upload"), payload, true, 32<<10, "MatrixRTC device signature upload", p.live)
	if e != nil {
		return e
	}
	var result struct {
		Failures map[string]json.RawMessage `json:"failures"`
	}
	if strictjson.Decode(raw, &result, false) != nil || len(result.Failures) != 0 || !p.live() {
		return ErrProvisioningScope
	}
	return nil
}

// UploadNewDevicePublicKeys writes only the self-signed public key document
// for this exact authenticated device. It never uploads one-time keys,
// changes credentials, or publishes a master or self-signing key.
func (p *DeviceProvisioning) UploadNewDevicePublicKeys(ctx context.Context, document json.RawMessage) error {
	if p == nil || !p.live() {
		return ErrProvisioningScope
	}
	var d struct {
		User       string                       `json:"user_id"`
		Device     string                       `json:"device_id"`
		Algorithms []id.Algorithm               `json:"algorithms"`
		Keys       map[string]string            `json:"keys"`
		Signatures map[string]map[string]string `json:"signatures"`
	}
	if len(document) > 16<<10 || strictjson.Decode(document, &d, true) != nil || d.User != p.user || d.Device != p.device ||
		len(d.Keys) != 2 || len(d.Signatures) != 1 || len(d.Signatures[p.user]) != 1 ||
		len(d.Algorithms) != 2 || (d.Algorithms[0] != id.AlgorithmMegolmV1 || d.Algorithms[1] != id.AlgorithmOlmV1) {
		return ErrProvisioningScope
	}
	sigKey, curveKey := d.Keys["ed25519:"+p.device], d.Keys["curve25519:"+p.device]
	if len(sigKey) != 43 || len(curveKey) != 43 {
		return ErrProvisioningScope
	}
	for _, k := range []string{sigKey, curveKey} {
		b, e := base64.RawStdEncoding.Strict().DecodeString(k)
		if e != nil || len(b) != 32 || base64.RawStdEncoding.EncodeToString(b) != k {
			return ErrProvisioningScope
		}
	}
	ok, e := signatures.VerifySignatureJSON(document, id.UserID(p.user), p.device, id.Ed25519(sigKey))
	if e != nil || !ok {
		return ErrProvisioningScope
	}
	req := struct {
		Keys json.RawMessage `json:"device_keys"`
	}{document}
	raw, e := p.a.requestIfCurrent(ctx, http.MethodPost, p.a.endpoint("_matrix", "client", "v3", "keys", "upload"), req, true, 32<<10, "MatrixRTC dedicated device key upload", p.live)
	if e != nil {
		return e
	}
	var answer struct {
		Counts map[string]int `json:"one_time_key_counts"`
	}
	if strictjson.Decode(raw, &answer, false) != nil || answer.Counts == nil || !p.live() {
		return ErrProvisioningScope
	}
	return nil
}

// Identity describes the separately authenticated login used by this lane.
// It does not contain the session token.
func (p *DeviceProvisioning) Identity() DeviceInboxIdentity {
	if p == nil {
		return DeviceInboxIdentity{}
	}
	return DeviceInboxIdentity{Homeserver: strings.TrimRight(p.a.homeserver.base.String(), "/"), User: p.user, Device: p.device}
}

// OwnOneTimeKeyCount sends the conventional empty upload/query. It verifies
// availability only, never treats a count as proof of a specific key upload.
func (p *DeviceProvisioning) OwnOneTimeKeyCount(ctx context.Context) (int, error) {
	return p.uploadOneTimeKeys(ctx, nil)
}

// UploadOwnOneTimeKeys allows only one-use signed Curve25519 keys for this
// authenticated login, not fallback, device, or cross-signing keys.
func (p *DeviceProvisioning) UploadOwnOneTimeKeys(ctx context.Context, signer id.Ed25519, keys map[string]json.RawMessage) (int, error) {
	if p == nil || !p.live() || len(keys) == 0 || len(keys) > 50 {
		return 0, ErrProvisioningScope
	}
	seen := make(map[string]bool, len(keys))
	for name, raw := range keys {
		alg, encodedID, ok := strings.Cut(name, ":")
		decoded, e := base64.RawStdEncoding.Strict().DecodeString(encodedID)
		if !ok || alg != "signed_curve25519" || e != nil || len(decoded) != 4 ||
			base64.RawStdEncoding.EncodeToString(decoded) != encodedID {
			return 0, ErrProvisioningScope
		}
		var wire struct {
			Key        string                       `json:"key"`
			Signatures map[string]map[string]string `json:"signatures"`
		}
		if len(raw) > 4096 || strictjson.Decode(raw, &wire, true) != nil || len(wire.Signatures) != 1 || len(wire.Signatures[p.user]) != 1 ||
			len(wire.Key) != 43 || seen[wire.Key] {
			return 0, ErrProvisioningScope
		}
		pub, e := base64.RawStdEncoding.Strict().DecodeString(wire.Key)
		if e != nil || len(pub) != 32 || base64.RawStdEncoding.EncodeToString(pub) != wire.Key {
			return 0, ErrProvisioningScope
		}
		seen[wire.Key] = true
		valid, e := signatures.VerifySignatureJSON(raw, id.UserID(p.user), p.device, signer)
		if e != nil || !valid {
			return 0, ErrProvisioningScope
		}
	}
	return p.uploadOneTimeKeys(ctx, keys)
}

func (p *DeviceProvisioning) uploadOneTimeKeys(ctx context.Context, keys map[string]json.RawMessage) (int, error) {
	if p == nil || !p.live() {
		return 0, ErrProvisioningScope
	}
	var req struct {
		Keys map[string]json.RawMessage `json:"one_time_keys,omitempty"`
	}
	req.Keys = keys
	raw, e := p.a.requestIfCurrent(ctx, http.MethodPost, p.a.endpoint("_matrix", "client", "v3", "keys", "upload"), req, true, 32<<10, "MatrixRTC one-time key operation", p.live)
	if e != nil {
		return 0, e
	}
	var reply struct {
		Counts map[string]int `json:"one_time_key_counts"`
	}
	if strictjson.Decode(raw, &reply, false) != nil || reply.Counts == nil || !p.live() {
		return 0, ErrProvisioningScope
	}
	count := reply.Counts["signed_curve25519"]
	if count < 0 || count > 100 {
		return 0, ErrProvisioningScope
	}
	return count, nil
}

// NewScopedSDKClient constructs the exact verified device client without
// exposing its token to the caller, and with the RTC-only HTTP policy.
func (p *DeviceProvisioning) NewScopedSDKClient() (*mautrix.Client, error) {
	if p == nil || !p.live() {
		return nil, ErrProvisioningScope
	}
	c, e := mautrix.NewClient(p.a.homeserver.base.String(), id.UserID(p.user), p.a.homeserver.token)
	if e != nil {
		return nil, ErrProvisioningScope
	}
	c.DeviceID = id.DeviceID(p.device)
	c.Client = p.a.SDKClientHTTP()
	c.DefaultHTTPRetries = 0
	return c, nil
}
