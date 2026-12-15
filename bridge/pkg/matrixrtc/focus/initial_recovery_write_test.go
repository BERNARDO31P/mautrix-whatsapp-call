package focus

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"testing"
)

func TestBootstrapRecoveryUploadAllowsOnlyBoundDocuments(t *testing.T) {
	key := base64.RawStdEncoding.EncodeToString(make([]byte, 24))
	iv := base64.RawStdEncoding.EncodeToString(make([]byte, 16))
	mac := base64.RawStdEncoding.EncodeToString(make([]byte, 32))
	encoded := base64.RawStdEncoding.EncodeToString(make([]byte, 43))
	for _, tc := range []struct {
		kind        InitialRecoveryDocument
		body, event string
	}{
		{InitialStorageMetadata, `{"algorithm":"m.secret_storage.v1.aes-hmac-sha2","iv":"` + iv + `","mac":"` + mac + `"}`, metaSSSS + key},
		{InitialSelfSigningSecret, `{"encrypted":{"` + key + `":{"iv":"` + iv + `","mac":"` + mac + `","ciphertext":"` + encoded + `"}}}`, selfSSSS},
		{InitialDefaultStorageKey, `{"key":"` + key + `"}`, defaultSSSS},
		{InitialStorageMetadata, `{"algorithm":"bad","iv":"` + iv + `","mac":"` + mac + `"}`, ""},
		{InitialStorageMetadata, `{"algorithm":"m.secret_storage.v1.aes-hmac-sha2","passphrase":{},"iv":"` + iv + `","mac":"` + mac + `"}`, ""},
		{InitialSelfSigningSecret, `{"encrypted":{"other":{"iv":"` + iv + `","mac":"` + mac + `","ciphertext":"` + encoded + `"}}}`, ""},
		{InitialDefaultStorageKey, `{"key":"other"}`, ""},
		{InitialDefaultStorageKey, `{"KEY":"` + key + `"}`, ""},
		{42, `{"key":"` + key + `"}`, ""},
	} {
		writes := 0
		a := authForTest(t, func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/_matrix/client/v3/account/whoami" {
				return mockReply(200, `{"user_id":"@whatsapp_123:example.invalid","device_id":"GO_FIRST"}`), nil
			}
			writes++
			if tc.event == "" {
				t.Fatalf("invalid request escaped: %v", tc.kind)
			}
			data := requireRequest(t, r, "PUT", hsHost, "/_matrix/client/v3/user/"+initialGhost+"/account_data/"+tc.event, "Bearer "+clientBearer)
			if len(data) == 0 {
				t.Fatal("missing guarded upload body")
			}
			return mockReply(200, "{}"), nil
		})
		lane, err := a.OpenDeviceProvisioning(context.Background(), initialGhost, firstDevice, func() bool { return true })
		if err != nil {
			t.Fatal(err)
		}
		err = lane.WriteGuardedInitialRecoveryDocument(context.Background(), tc.kind, key, json.RawMessage(tc.body))
		if (err == nil) != (tc.event != "") || (writes == 1) != (tc.event != "") {
			t.Fatalf("unexpected upload result for kind %d: %v, writes %d", tc.kind, err, writes)
		}
	}
}
