package focus

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

const (
	StableRTCSlot      = "m.rtc.slot"
	UnstableRTCSlot    = "org.matrix.msc4143.rtc.slot"
	CallOwnershipField = "org.mautrix.whatsapp.call_id"
)

var ErrSlotState = errors.New("invalid or unresolved MatrixRTC slot state operation")

func validEventID(value string) bool {
	return strings.HasPrefix(value, "$") && len(value) > 1 && validSegment(value)
}

// PutOwnedRTCSlot publishes only the fixed encrypted m.call slot shape. The
// eligible owner must persist durable intent before using this operation.
func (a *Authorization) PutOwnedRTCSlot(ctx context.Context, room, slot, call string, stable bool) (string, error) {
	if !validRoom(room) || !validSegment(slot) || !strings.HasPrefix(slot, "m.call#") || !validSegment(call) {
		return "", ErrSlotState
	}
	eventType := UnstableRTCSlot
	if stable {
		eventType = StableRTCSlot
	}
	body := map[string]any{"status": "open", "application": map[string]string{"type": "m.call"},
		"encryption": map[string]string{"type": "m.per_member"}, CallOwnershipField: call}
	raw, err := a.request(ctx, http.MethodPut, a.endpoint("_matrix", "client", "v3", "rooms", room, "state", eventType, slot), body, true, limitTokenBytes, "MatrixRTC slot creation")
	if err != nil {
		return "", err
	}
	return decodeEventReceipt(raw)
}

// RedactOwnedRTCSlot targets one independently observed owned event, never a
// mutable state-key. Reconciling other participants' events is not permitted.
func (a *Authorization) RedactOwnedRTCSlot(ctx context.Context, room, eventID, transaction string) error {
	if !validRoom(room) || !validEventID(eventID) || !validSegment(transaction) {
		return ErrSlotState
	}
	body := map[string]string{"reason": "WhatsApp call ended"}
	raw, err := a.request(ctx, http.MethodPut, a.endpoint("_matrix", "client", "v3", "rooms", room, "redact", eventID, transaction), body, true, limitTokenBytes, "MatrixRTC slot withdrawal")
	if err != nil {
		return err
	}
	_, err = decodeEventReceipt(raw)
	return err
}

func decodeEventReceipt(raw []byte) (string, error) {
	var r struct {
		Event string `json:"event_id"`
	}
	if strictjson.Decode(raw, &r, false) != nil || !validEventID(r.Event) {
		return "", ErrSlotState
	}
	return r.Event, nil
}
