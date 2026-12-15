package focus

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

const (
	initialGhost = "@whatsapp_123:example.invalid"
	firstDevice  = "GO_FIRST"
)

func TestInitialKeyStateRequiresExactFreshDeviceAndDefinitiveAbsence(t *testing.T) {
	const prefix = "/_matrix/client/v3"
	const account = prefix + "/user/" + initialGhost + "/account_data/"
	const missing = `{"errcode":"M_NOT_FOUND","error":"not found"}`
	flow := []struct {
		verb, path, body string
		status           int
	}{
		{"GET", prefix + "/account/whoami", `{"user_id":"@whatsapp_123:example.invalid","device_id":"GO_FIRST"}`, 200},
		{"GET", prefix + "/account/whoami", `{"user_id":"@whatsapp_123:example.invalid","device_id":"GO_FIRST"}`, 200},
		{"GET", prefix + "/devices", `{"devices":[{"device_id":"GO_FIRST","display_name":"call worker"}]}`, 200},
		{"POST", prefix + "/keys/query", `{"device_keys":{"@whatsapp_123:example.invalid":{}},"failures":{}}`, 200},
		{"GET", account + defaultSSSS, missing, 404},
		{"GET", account + "m.cross_signing.master", missing, 404},
		{"GET", account + selfSSSS, missing, 404},
		{"GET", account + "m.cross_signing.user_signing", missing, 404},
		{"GET", account + "m.megolm_backup.v1", missing, 404},
		{"GET", prefix + "/room_keys/version", missing, 404},
		{"POST", prefix + "/keys/query", `{"device_keys":{},"failures":{},"master_keys":{},"self_signing_keys":{},"user_signing_keys":{}}`, 200},
		{"GET", prefix + "/devices", `{"devices":[{"device_id":"GO_FIRST"}]}`, 200},
		{"GET", account + defaultSSSS, missing, 404},
	}
	for _, tc := range []struct {
		name       string
		at, status int
		reply      string
		revoke     bool
	}{
		{"first device with no keys", -1, 0, "", false},
		{"token changed", 1, 200, `{"user_id":"@whatsapp_123:example.invalid","device_id":"OLD"}`, false},
		{"second device even without keys", 2, 200, `{"devices":[{"device_id":"GO_FIRST"},{"device_id":"OLD"}]}`, false},
		{"own keys already exist", 3, 200, `{"device_keys":{"@whatsapp_123:example.invalid":{"GO_FIRST":{}}}}`, false},
		{"other user response", 3, 200, `{"device_keys":{"@not-the-ghost:example.invalid":{}}}`, false},
		{"omitted devices", 3, 200, `{"failures":{}}`, false},
		{"duplicate absence code", 4, 404, `{"errcode":"M_FORBIDDEN","errcode":"M_NOT_FOUND"}`, false},
		{"proxy error", 4, 404, "<html>missing</html>", false},
		{"unsupported endpoint", 4, 404, `{"errcode":"M_UNRECOGNIZED"}`, false},
		{"forbidden masquerades as missing", 5, 403, missing, false},
		{"self signing secret exists", 6, 200, "{}", false},
		{"revoked during response", 9, 404, missing, true},
		{"backup exists", 9, 200, `{"version":"1"}`, false},
		{"late master publication", 10, 200, `{"device_keys":{},"master_keys":{"@whatsapp_123:example.invalid":{}}}`, false},
		{"late key query failure", 10, 200, `{"device_keys":{},"failures":{"example.invalid":{}}}`, false},
		{"late malformed cross-signing state", 10, 200, `{"device_keys":{},"self_signing_keys":null}`, false},
		{"late additional device", 11, 200, `{"devices":[{"device_id":"GO_FIRST"},{"device_id":"ADDED"}]}`, false},
		{"late storage selector", 12, 200, `{"key":"changed"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls, live := 0, true
			a := authForTest(t, func(r *http.Request) (*http.Response, error) {
				if calls >= len(flow) {
					t.Fatalf("unexpected request: %s", r.URL)
				}
				step := flow[calls]
				i := calls
				calls++
				if r.Method != step.verb || r.URL.Path != step.path || r.URL.Host != hsHost || r.URL.Scheme != "https" ||
					r.Header.Get("Authorization") != "Bearer "+clientBearer || r.URL.RawQuery != "" {
					t.Fatalf("request %d escaped authentication or binding: %s %s", i, r.Method, r.URL)
				}
				if r.Method == "POST" {
					raw := requireRequest(t, r, "POST", hsHost, step.path, "Bearer "+clientBearer)
					if len(raw) != 2 || string(raw["device_keys"]) != `{"@whatsapp_123:example.invalid":[]}` {
						t.Fatal("first-time query was not scoped to the exact ghost")
					}
				}
				if tc.at == i {
					live = !tc.revoke
					return mockReply(tc.status, tc.reply), nil
				}
				return mockReply(step.status, step.body), nil
			})
			p, err := a.OpenDeviceProvisioning(context.Background(), initialGhost, firstDevice, func() bool { return live })
			if err != nil {
				t.Fatal(err)
			}
			err = p.CheckInitialKeyState(context.Background())
			if tc.at == -1 {
				if err != nil || calls != len(flow) {
					t.Fatalf("valid observations rejected after %d requests: %v", calls, err)
				}
			} else if !errors.Is(err, ErrInitialKeyState) || calls != tc.at+1 {
				t.Fatalf("ambiguous observations not stopped at %d: %v after %d requests", tc.at, err, calls)
			}
		})
	}
}

func TestBootstrapRecoveryReadBindsKnownEventAndScopesAbsence(t *testing.T) {
	for _, tc := range []struct {
		name, body       string
		httpStatus       int
		absence, failure bool
	}{
		{"valid explicit absence", `{"errcode":"M_NOT_FOUND"}`, 404, true, false},
		{"empty but present", `{}`, 200, false, false},
		{"malformed success", `null`, 200, false, true},
		{"misleading status", `{"errcode":"M_NOT_FOUND"}`, 502, false, true},
		{"mixed message", `{"errcode":"M_NOT_FOUND","errcode":"M_NOT_FOUND"}`, 404, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			a := authForTest(t, func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer "+clientBearer || r.URL.Scheme != "https" || r.URL.Host != hsHost || r.URL.RawQuery != "" {
					t.Fatal("bootstrap read escaped the authenticated home")
				}
				if r.URL.Path == "/_matrix/client/v3/account/whoami" {
					return mockReply(200, `{"user_id":"@whatsapp_123:example.invalid","device_id":"GO_FIRST"}`), nil
				}
				if r.URL.EscapedPath() != "/_matrix/client/v3/user/"+initialGhost+"/account_data/m.secret_storage.key.key%2Fpart" {
					t.Fatalf("wrong bootstrap account-data path: %s", r.URL.EscapedPath())
				}
				return mockReply(tc.httpStatus, tc.body), nil
			})
			lane, err := a.OpenDeviceProvisioning(context.Background(), initialGhost, firstDevice, func() bool { return true })
			if err != nil {
				t.Fatal(err)
			}
			doc, absent, err := lane.ReadInitialRecoveryDocument(context.Background(), InitialStorageMetadata, "key/part")
			if tc.absence != absent || (err != nil) != tc.failure || (len(doc) > 0) == (tc.absence || tc.failure) {
				t.Fatalf("unexpected observation absent=%t bytes=%d error=%v", absent, len(doc), err)
			}
			if _, absent, err := lane.ReadInitialRecoveryDocument(context.Background(), InitialSelfSigningSecret, "unexpected"); absent || err == nil || calls != 2 {
				t.Fatal("unbound event request was attempted")
			}
		})
	}
}
