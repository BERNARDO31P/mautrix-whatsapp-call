package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

var ErrScopedDevice = errors.New("invalid or obsolete MatrixRTC key recipient")

type matrixSDKTransport struct {
	scheme, host, basePrefix string
	inner                    http.RoundTripper
	owner                    *Authorization
}

func (t matrixSDKTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != t.scheme || req.URL.Host != t.host || req.URL.User != nil || req.URL.Opaque != "" ||
		(req.Host != "" && req.Host != req.URL.Host) || req.URL.RawQuery != "" || req.URL.ForceQuery || req.URL.Fragment != "" ||
		req.Method != http.MethodPost || req.URL.EscapedPath() != t.basePrefix+"/_matrix/client/v3/keys/query" ||
		req.Header.Get("Authorization") != "Bearer "+t.owner.homeserver.token {
		return nil, ErrScopedDevice
	}
	// The prepared crypto SDK may read device metadata, but all claims,
	// to-device sends and account updates must use their typed adapters.
	req = req.Clone(req.Context())
	req.GetBody = nil
	transport := t.inner
	if transport == nil {
		transport = http.DefaultTransport
	}
	return transport.RoundTrip(req)
}

// SDKClientHTTP scopes an exclusively prepared Go Matrix client to the
// single read-only device query route at the verified origin. No direct
// SDK writes, automatic redirects or credential forwarding.
func (a *Authorization) SDKClientHTTP() *http.Client {
	d := a.homeserver
	output := d.client
	output.Transport = matrixSDKTransport{d.base.Scheme, d.base.Host, strings.TrimRight(d.base.EscapedPath(), "/"), d.client.Transport, a}
	return &output
}

func (a *Authorization) SendScopedOlm(ctx context.Context, user, device, curve, txn string, raw json.RawMessage, current func() bool) error {
	if a == nil || !validUser(user) || !validSegment(device) || device == "*" || !validSegment(curve) || !validSegment(txn) || len(raw) > 64*1024 || current == nil {
		return ErrScopedDevice
	}
	var candidate struct {
		Algorithm  string `json:"algorithm"`
		Sender     string `json:"sender_key"`
		Ciphertext map[string]struct {
			Type *uint8 `json:"type"`
			Body string `json:"body"`
		} `json:"ciphertext"`
	}
	if strictjson.Decode(raw, &candidate, true) != nil || candidate.Algorithm != "m.olm.v1.curve25519-aes-sha2" ||
		!validSegment(candidate.Sender) || len(candidate.Ciphertext) != 1 {
		return ErrScopedDevice
	}
	only, ok := candidate.Ciphertext[curve]
	if !ok || only.Type == nil || *only.Type > 1 || len(only.Body) < 16 {
		return ErrScopedDevice
	}
	payload := struct {
		Messages map[string]map[string]json.RawMessage `json:"messages"`
	}{
		map[string]map[string]json.RawMessage{user: {device: raw}},
	}
	response, err := a.requestIfCurrent(ctx, http.MethodPut, a.endpoint("_matrix", "client", "v3", "sendToDevice", "m.room.encrypted", txn),
		payload, true, limitTokenBytes, "scoped MatrixRTC key distribution", current)
	if err != nil {
		return err
	}
	return requireJSONObject(response, "scoped MatrixRTC key distribution")
}

func (a *Authorization) OwnsSDKClient(client *http.Client) bool {
	if a == nil || client == nil {
		return false
	}
	scoped, ok := client.Transport.(matrixSDKTransport)
	return ok && scoped.owner == a
}

// ClaimScopedSignedOneTimeKey asks the verified homeserver for one exact
// device. It returns the signed JSON, which must be verified against the
// independently approved device before any Olm session is created.
func (a *Authorization) ClaimScopedSignedOneTimeKey(ctx context.Context, user, device string, live func() bool) (json.RawMessage, error) {
	if a == nil || !validUser(user) || !validSegment(device) || device == "*" || live == nil {
		return nil, ErrScopedDevice
	}
	payload := struct {
		Keys    map[string]map[string]string `json:"one_time_keys"`
		Timeout int                          `json:"timeout"`
	}{map[string]map[string]string{user: {device: "signed_curve25519"}}, 4000}
	raw, err := a.requestIfCurrent(ctx, http.MethodPost, a.endpoint("_matrix", "client", "v3", "keys", "claim"), payload, true, limitTokenBytes, "scoped MatrixRTC one-time key claim", live)
	if err != nil {
		return nil, err
	}
	var envelope struct {
		Keys     map[string]map[string]map[string]json.RawMessage `json:"one_time_keys"`
		Failures map[string]json.RawMessage                       `json:"failures"`
	}
	if strictjson.Decode(raw, &envelope, false) != nil || len(envelope.Failures) != 0 || len(envelope.Keys) != 1 ||
		len(envelope.Keys[user]) != 1 || len(envelope.Keys[user][device]) != 1 {
		return nil, ErrScopedDevice
	}
	for name, key := range envelope.Keys[user][device] {
		if !strings.HasPrefix(name, "signed_curve25519:") || len(name) <= len("signed_curve25519:") || !validSegment(name) {
			return nil, ErrScopedDevice
		}
		if !live() {
			return nil, ErrStalePublication
		}
		return key, nil
	}
	return nil, ErrScopedDevice
}
