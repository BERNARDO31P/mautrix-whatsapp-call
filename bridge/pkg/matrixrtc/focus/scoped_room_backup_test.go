package focus

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/backup"
)

func TestScopedMegolmBackupTransportUsesOnlyCurrentExactVersionAndRoom(t *testing.T) {
	k, e := backup.NewMegolmBackupKey()
	if e != nil {
		t.Fatal(e)
	}
	enc, e := backup.EncryptSessionData(k, map[string]string{"session_key": "not a real key"})
	if e != nil {
		t.Fatal(e)
	}
	cipher, e := json.Marshal(enc)
	if e != nil {
		t.Fatal(e)
	}
	record, e := json.Marshal(mautrix.ReqKeyBackupData{IsVerified: true, SessionData: cipher})
	if e != nil {
		t.Fatal(e)
	}
	writes := 0
	a := authForTest(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/_matrix/client/v3/account/whoami" {
			return mockReply(200, "{\"user_id\":\"@whatsapp_123:example.invalid\",\"device_id\":\"GO_FIRST\"}"), nil
		}
		writes++
		if r.URL.Query().Get("version") != "version+7" || len(r.URL.Query()) != 1 {
			t.Fatal("backup version was widened or changed")
		}
		request := requireRequest(t, r, "PUT", hsHost, "/_matrix/client/v3/room_keys/keys/!room:example.invalid/session", "Bearer "+clientBearer)
		if len(request) != 4 {
			t.Fatal("backup sent unrelated data")
		}
		return mockReply(200, "{\"count\":1,\"etag\":\"current\"}"), nil
	})
	lane, e := a.OpenDeviceProvisioning(context.Background(), initialGhost, firstDevice, func() bool { return true })
	if e != nil {
		t.Fatal(e)
	}
	for _, tc := range []struct {
		room, version string
		alive         bool
		ok            bool
	}{
		{"!room:example.invalid", "version+7", true, true},
		{"!room:example.invalid", "version+7", false, false},
		{"!room:example.invalid", "*", true, false},
		{"", "version+7", true, false},
	} {
		e := lane.PutScopedMegolmBackupSession(context.Background(), tc.room, "session", tc.version, record, func() bool { return tc.alive })
		if (e == nil) != tc.ok {
			t.Fatalf("scoped upload result: %v", e)
		}
	}
	if writes != 1 {
		t.Fatalf("unapproved extra writes: %d", writes)
	}
}
