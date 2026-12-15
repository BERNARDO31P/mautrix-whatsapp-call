package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

var (
	ErrStickyUnsupported = errors.New("homeserver does not advertise MSC4354 sticky events")
	ErrStalePublication  = errors.New("MatrixRTC publication is no longer current")
)

func (a *Authorization) AllowsTarget(target Target) bool {
	return a != nil && target.valid(a.local)
}

type StickyCapability struct {
	origin  *Authorization
	expires time.Time
}

// StickyEvents checks the pinned homeserver's capability before using an
// endpoint which could otherwise silently ignore sticky duration.
func (a *Authorization) StickyEvents(ctx context.Context) (StickyCapability, error) {
	if a == nil || a.homeserver == nil {
		return StickyCapability{}, ErrStickyUnsupported
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	raw, err := a.request(ctx, http.MethodGet, a.endpoint("_matrix", "client", "versions"), nil, false, limitTokenBytes, "MatrixRTC sticky capability")
	if err != nil {
		return StickyCapability{}, err
	}
	var v struct {
		Unstable map[string]bool `json:"unstable_features"`
	}
	if strictjson.Decode(raw, &v, false) != nil || !v.Unstable["org.matrix.msc4354"] {
		return StickyCapability{}, ErrStickyUnsupported
	}
	return StickyCapability{a, time.Now().Add(30 * time.Second)}, nil
}

// SendEncryptedSticky sends only a genuine Megolm envelope to the existing
// pinned homeserver. Neither sticky membership IDs nor server cookies belong
// outside the ciphertext. The caller retains transaction and phase ownership.
func (a *Authorization) SendEncryptedSticky(ctx context.Context, capability StickyCapability, room, txn string, duration time.Duration, raw json.RawMessage, current func() bool) (string, error) {
	if duration < time.Millisecond {
		return "", ErrSlotState
	}
	return a.sendEncryptedRTC(ctx, capability, room, txn, duration, raw, current)
}

// SendEncryptedRTCTimeline emits a non-sticky RTC notification. It cannot
// silently downgrade a sticky send; callers must choose this route explicitly.
func (a *Authorization) SendEncryptedRTCTimeline(ctx context.Context, room, txn string, raw json.RawMessage, current func() bool) (string, error) {
	return a.sendEncryptedRTC(ctx, StickyCapability{}, room, txn, 0, raw, current)
}

func (a *Authorization) sendEncryptedRTC(ctx context.Context, capability StickyCapability, room, txn string, duration time.Duration, raw json.RawMessage, current func() bool) (string, error) {
	if a == nil || duration > 0 && (capability.origin != a || !time.Now().Before(capability.expires)) || !validRoom(room) ||
		!validSegment(txn) || duration < 0 || duration > time.Hour || duration%time.Millisecond != 0 ||
		current == nil || len(raw) > 128*1024 {
		return "", ErrSlotState
	}
	var envelope struct {
		Algorithm  string `json:"algorithm"`
		Ciphertext string `json:"ciphertext"`
		SessionID  string `json:"session_id"`
		SenderKey  string `json:"sender_key,omitempty"`
		DeviceID   string `json:"device_id,omitempty"`
		Reference  *struct {
			Relation string `json:"rel_type"`
			Event    string `json:"event_id"`
		} `json:"m.relates_to,omitempty"`
	}
	// Do not accept an ordinary event, top-level clear metadata or a room key;
	// use only this explicit Megolm transport shape.
	if strictjson.Decode(raw, &envelope, true) != nil || envelope.Algorithm != "m.megolm.v1.aes-sha2" ||
		!validSegment(envelope.SessionID) || len(envelope.Ciphertext) < 75 ||
		(envelope.Reference != nil && (envelope.Reference.Relation != "m.reference" || !validEventID(envelope.Reference.Event))) {
		return "", ErrSlotState
	}
	endpoint, err := url.Parse(a.endpoint("_matrix", "client", "v3", "rooms", room, "send", "m.room.encrypted", txn))
	if err != nil {
		return "", ErrSlotState
	}
	q := endpoint.Query()
	if duration > 0 {
		q.Set("org.matrix.msc4354.sticky_duration_ms", strconv.FormatInt(duration.Milliseconds(), 10))
	}
	endpoint.RawQuery = q.Encode()
	if !current() {
		return "", ErrStalePublication
	}
	body, err := a.requestIfCurrent(ctx, http.MethodPut, endpoint.String(), envelope, true, limitTokenBytes, "encrypted MatrixRTC sticky event", func() bool {
		return (duration == 0 || time.Now().Before(capability.expires)) && current()
	})
	if err != nil {
		return "", err
	}
	return decodeEventReceipt(body)
}
