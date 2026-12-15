//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"maunium.net/go/mautrix/crypto/canonicaljson"
)

type issueHTTP func(*http.Request) (*http.Response, error)

func (f issueHTTP) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func exactOldSignedKeys(t *testing.T, u, device string) (string, string) {
	t.Helper()
	encode := base64.RawStdEncoding.EncodeToString
	makeKey := func() (string, ed25519.PrivateKey) {
		p, secret, e := ed25519.GenerateKey(rand.Reader)
		if e != nil {
			t.Fatal(e)
		}
		return encode(p), secret
	}
	mp, master := makeKey()
	sp, self := makeKey()
	dp, dpriv := makeKey()
	curve := make([]byte, 32)
	if _, e := rand.Read(curve); e != nil {
		t.Fatal(e)
	}
	sign := func(obj map[string]any, k ed25519.PrivateKey) string {
		raw, e := canonicaljson.Marshal(obj)
		if e != nil {
			t.Fatal(e)
		}
		return encode(ed25519.Sign(k, raw))
	}
	root := map[string]any{"user_id": u, "usage": []string{"master"}, "keys": map[string]string{"ed25519:" + mp: mp}}
	child := map[string]any{"user_id": u, "usage": []string{"self_signing"}, "keys": map[string]string{"ed25519:" + sp: sp}}
	child["signatures"] = map[string]map[string]string{u: {"ed25519:" + mp: sign(child, master)}}
	d := map[string]any{"user_id": u, "device_id": device, "keys": map[string]string{"ed25519:" + device: dp, "curve25519:" + device: encode(curve)}}
	d["signatures"] = map[string]map[string]string{u: {"ed25519:" + device: sign(d, dpriv), "ed25519:" + sp: sign(d, self)}}
	buf, e := json.Marshal(map[string]any{
		"master_keys": map[string]any{u: root}, "self_signing_keys": map[string]any{u: child},
		"device_keys": map[string]any{u: map[string]any{device: d}},
	})
	if e != nil {
		t.Fatal(e)
	}
	return mp, string(buf)
}

func TestScopedMigrationIssuanceStoresOneFreshDeviceWithoutReadingOrReplacingFallbackToken(t *testing.T) {
	for _, fail := range []bool{false, true} {
		label := "success"
		if fail {
			label = "ambiguous-login"
		}
		t.Run(label, func(t *testing.T) {
			v := migrationFixture(t)
			mp, signed := exactOldSignedKeys(t, v.device.User, v.device.FallbackDevice)
			reg := filepath.Join(filepath.Dir(v.fallback), "owned-appservice.yaml")
			if e := os.WriteFile(reg, []byte("as_token: synthetic-appservice\nsender_localpart: bot\nnamespaces:\n  users:\n  - exclusive: true\n    regex: '@fixture:example\\.org'\n"), 0600); e != nil {
				t.Fatal(e)
			}
			target := issueTarget{Login: v.device.Login, User: v.device.User, FallbackDevice: v.device.FallbackDevice, ApprovedMaster: mp}
			p := issuePlan{GoState: v.config.StateDir, NativeState: v.fallback, Homeserver: "https://example.org",
				MatrixServer: "example.org", FocusServer: "example.org", Registration: reg, Profiles: []issueTarget{target}}
			nquery, nlogin, nwho := 0, 0, 0
			rt := issueHTTP(func(req *http.Request) (*http.Response, error) {
				if req.URL.Host != "example.org" || req.URL.Scheme != "https" || req.GetBody != nil {
					t.Fatal("credential request left the pinned homeserver or allowed replay")
				}
				reply := func(body string) (*http.Response, error) {
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
				}
				switch req.URL.Path {
				case "/_matrix/client/v3/keys/query":
					nquery++
					if req.Header.Get("Authorization") != "Bearer synthetic-appservice" || req.Method != "POST" {
						t.Fatal("wrong fallback key query direction")
					}
					return reply(signed)
				case "/_matrix/client/v3/login":
					nlogin++
					var body map[string]json.RawMessage
					if json.NewDecoder(req.Body).Decode(&body) != nil || req.Header.Get("Authorization") != "Bearer synthetic-appservice" ||
						body["device_id"] != nil || !strings.Contains(string(body["identifier"]), target.User) {
						t.Fatal("wrong scoped fresh identity or reused existing device")
					}
					if fail {
						return nil, errors.New("synthetic ambiguous response")
					}
					return reply(`{"user_id":"@fixture:example.org","device_id":"NEW_GO","access_token":"synthetic-fresh-token"}`)
				case "/_matrix/client/v3/account/whoami":
					nwho++
					if req.Header.Get("Authorization") != "Bearer synthetic-fresh-token" {
						t.Fatal("using prior or appservice token for exact device ownership")
					}
					return reply(`{"user_id":"@fixture:example.org","device_id":"NEW_GO"}`)
				default:
					t.Fatal("unexpected Matrix operation")
					return nil, nil
				}
			})
			out, e := issueReplacementTransport(context.Background(), p, target, rt)
			if (e != nil) != fail || nquery != 1 || nlogin != 1 {
				t.Fatal("initial issuance outcome not verified:", e, nquery, nlogin)
			}
			next, e := issueReplacementTransport(context.Background(), p, target, rt)
			if nlogin != 1 || nquery != 1 || (e != nil) != fail || out != next {
				t.Fatal("resuming repeated request or produced different credentials:", e)
			}
			if fail {
				if nwho != 0 || out != "" {
					t.Fatal("ambiguous issuance reported ready")
				}
				return
			}
			buf, e := os.ReadFile(out)
			var got issuedProfile
			if e != nil || json.Unmarshal(buf, &got) != nil || nwho != 1 ||
				got.Profile.Device != "NEW_GO" || got.Profile.FallbackDevice != v.device.FallbackDevice ||
				strings.Contains(string(buf), "synthetic-fresh-token") {
				t.Fatal("completion was not pinned to the new verified device without token disclosure", e)
			}
			if got, e := os.ReadFile(v.marker); e != nil || string(got) != string(v.markerBytes) {
				t.Fatal("issuance changed native state")
			}
		})
	}
}

func TestIssuanceRequiresAnExclusiveExactNamespaceAndRejectsDuplicateYAML(t *testing.T) {
	const user = "@ghost:example.org"
	const good = "as_token: fixture\nsender_localpart: bot\nnamespaces:\n    users:\n    - exclusive: true\n      regex: '@ghost:example\\.org'\n"
	if _, e := registrationForUser([]byte(good), user, "example.org"); e != nil {
		t.Fatal("valid exact namespace refused:", e)
	}
	for _, invalid := range []string{strings.Replace(good, "true", "false", 1), strings.Replace(good, "@ghost:", "ghost:", 1),
		good + "as_token: other\n", good + "---\nas_token: other\n"} {
		if _, e := registrationForUser([]byte(invalid), user, "example.org"); e == nil {
			t.Fatal("unscoped or ambiguous registration accepted")
		}
	}
}
