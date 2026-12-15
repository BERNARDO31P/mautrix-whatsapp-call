package leave

import (
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"context"
	"encoding/json"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

// MatrixBackend composes guarded HTTPS routes with the recovery coordinator.
// Identity/slot locks, and the decision to recover this call, remain with the
// outer worker.
type MatrixBackend struct{ *focus.Authorization }

var _ Backend = MatrixBackend{}

func (b MatrixBackend) ReadAuthoritative(ctx context.Context, room string) ([]StateEvent, error) {
	if b.Authorization == nil {
		return nil, ErrUnsettled
	}
	list, err := b.ReadRoomState(ctx, room)
	if err != nil {
		return nil, err
	}
	if len(list) > 20000 {
		return nil, ErrUnsettled
	}
	out := make([]StateEvent, 0, len(list))
	for _, raw := range list {
		var e struct {
			Type     string          `json:"type"`
			StateKey *string         `json:"state_key"`
			Sender   string          `json:"sender"`
			ID       string          `json:"event_id"`
			Content  json.RawMessage `json:"content"`
			Unsigned json.RawMessage `json:"unsigned"`
		}
		if strictjson.Decode(raw, &e, false) != nil || e.Type == "" {
			return nil, ErrUnsettled
		}
		if e.Type != stateType {
			continue
		}
		if e.StateKey == nil {
			return nil, ErrUnsettled
		}
		out = append(out, StateEvent{Type: e.Type, StateKey: *e.StateKey, Sender: e.Sender, EventID: e.ID, Content: e.Content, Unsigned: e.Unsigned})
	}
	return out, nil
}
