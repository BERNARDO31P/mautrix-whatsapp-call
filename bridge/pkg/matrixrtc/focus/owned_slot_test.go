package focus

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
)

func TestOwnedSlotWireCreatesEncryptedStateAndRedactsSpecificEvent(t *testing.T) {
	const room = "!room:example.invalid"
	calls := 0
	auth := authForTest(t, func(req *http.Request) (*http.Response, error) {
		calls++
		switch calls {
		case 1:
			data := requireRequest(t, req, http.MethodPut, hsHost, "/_matrix/client/v3/rooms/!room:example.invalid/state/m.rtc.slot/m.call#room", "Bearer "+clientBearer)
			var field map[string]string
			if string(data[CallOwnershipField]) != "\"call\"" || json.Unmarshal(data["encryption"], &field) != nil || field["type"] != "m.per_member" {
				t.Fatal("slot creation did not preserve ownership or per-member encryption")
			}
		case 2:
			requireRequest(t, req, http.MethodPut, hsHost, "/_matrix/client/v3/rooms/!room:example.invalid/redact/$event/unique", "Bearer "+clientBearer)
		default:
			t.Fatal("unexpected extra state request")
		}
		return mockReply(200, `{"event_id":"$event"}`), nil
	})
	event, err := auth.PutOwnedRTCSlot(context.Background(), room, "m.call#room", "call", true)
	if err != nil || event != "$event" {
		t.Fatal("owned slot not created")
	}
	if err = auth.RedactOwnedRTCSlot(context.Background(), room, event, "unique"); err != nil || calls != 2 {
		t.Fatal("owned event redaction not confirmed")
	}
}
