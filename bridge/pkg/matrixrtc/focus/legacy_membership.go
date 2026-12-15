package focus

import (
	"context"
	"strings"
)

type LegacyJoin struct {
	Room, Slot, User, Device string
	Target                   Target
	CreatedMS, ExpiresMS     uint64
	Video                    bool
}

// PublishLegacyMembership is the non-encrypted room-state dialect used for
// compatibility. It sends signalling only; media and key delivery remain
// encrypted. created_ts is pinned across refreshes of one participation.
func (a *Authorization) PublishLegacyMembership(ctx context.Context, j LegacyJoin, current func() bool) (string, error) {
	if a == nil || !validRoom(j.Room) || !validUser(j.User) || !validSegment(j.Device) ||
		!validSegment(j.Slot) || !strings.HasPrefix(j.Slot, "m.call#") || len(j.Slot) <= len("m.call#") ||
		j.CreatedMS == 0 || j.ExpiresMS == 0 || j.Target.Flow != LegacyOpenID || !a.AllowsTarget(j.Target) || current == nil {
		return "", ErrSlotState
	}
	call := strings.TrimPrefix(j.Slot, "m.call#")
	if call == "room" || call == "ROOM" {
		call = ""
	}
	key := "_" + j.User + "_" + j.Device + "_m.call" + call
	intent := "audio"
	if j.Video {
		intent = "video"
	}
	body := map[string]any{
		"application": "m.call", "call_id": call, "scope": "m.room", "device_id": j.Device, "membershipID": j.User + ":" + j.Device,
		"created_ts": j.CreatedMS, "expires": j.ExpiresMS, "m.call.intent": intent,
		"focus_active":   map[string]string{"type": "livekit", "focus_selection": "multi_sfu"},
		"foci_preferred": []map[string]string{{"type": "livekit", "livekit_service_url": j.Target.URL, "livekit_alias": j.Room}},
	}
	raw, err := a.requestIfCurrent(ctx, "PUT", a.endpoint("_matrix", "client", "v3", "rooms", j.Room, "state", legacyMemberEvent, key), body, true, limitTokenBytes, "MatrixRTC legacy membership publication", current)
	if err != nil {
		return "", err
	}
	return decodeEventReceipt(raw)
}
