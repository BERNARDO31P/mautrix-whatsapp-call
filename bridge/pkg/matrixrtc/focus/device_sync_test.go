package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestDeviceSyncSeparatesVerifiedIdentityAndCommittedExtensionCursor(t *testing.T) {
	calls := 0
	auth := authForTest(t, func(req *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			if req.URL.Path != "/_matrix/client/v3/account/whoami" {
				t.Fatal("missing identity check")
			}
			return mockReply(200, `{"user_id":"@owner:matrix.example.invalid","device_id":"EXACT"}`), nil
		}
		if req.URL.Path != "/_matrix/client/v4/sync" || req.Method != "POST" || req.URL.Query().Get("pos") != "room-transport-position" {
			t.Fatal("wrong verified device sync endpoint")
		}
		var v struct {
			Extensions map[string]struct {
				Since string `json:"since"`
				Limit int    `json:"limit"`
			} `json:"extensions"`
		}
		if err := json.NewDecoder(req.Body).Decode(&v); err != nil || len(v.Extensions) != 1 || v.Extensions["to_device"].Since != "12" || v.Extensions["to_device"].Limit != 32 {
			t.Fatal("global room token or raw cursor used as acknowledgement")
		}
		return mockReply(200, `{"pos":"new-transport","extensions":{"to_device":{"next_batch":"15","events":[]}}}`), nil
	})
	current := true
	reader, err := auth.OpenVerifiedDeviceInbox(context.Background(), "@owner:matrix.example.invalid", "EXACT", func() bool { return current })
	if err != nil {
		t.Fatal(err)
	}
	d, err := reader.ReadDeviceDelta(context.Background(), DeviceSyncRequest{StableSync: true, Connection: "crypto-lane", Position: "room-transport-position", Since: "12", Timeout: time.Second})
	if err != nil || d.Next != "15" || d.Position != "new-transport" || len(d.Events) != 0 {
		t.Fatal("two cursors were conflated")
	}
	current = false
	if _, err = reader.ReadDeviceDelta(context.Background(), DeviceSyncRequest{}); !errors.Is(err, ErrDeviceSync) || calls != 2 {
		t.Fatal("retired client still acknowledged inbox")
	}
}
