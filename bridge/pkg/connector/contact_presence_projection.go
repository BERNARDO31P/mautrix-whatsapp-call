package connector

import "time"

// A recipient-specific response, never sent to the Matrix global presence store.
type scopedMatrixPresenceEvent struct {
	Type    string                      `json:"type"`
	Sender  string                      `json:"sender"`
	Content scopedMatrixPresenceContent `json:"content"`
}

type scopedMatrixPresenceContent struct {
	Presence      string `json:"presence"`
	LastActiveAgo *int64 `json:"last_active_ago,omitempty"`
	// WhatsApp presence does not prove current activity. Explicit false also
	// clears a previous true value and emits the SDK CurrentlyActive event.
	CurrentlyActive bool `json:"currently_active"`
}

const maxMatrixPresenceAgeMillis int64 = 1<<53 - 1

// Matrix ages are integer milliseconds. Avoid time.Duration saturation and
// omit ages that cannot be represented exactly by a JavaScript safe integer.
func contactLastSeenAgeMillis(lastSeen, now time.Time) (int64, bool) {
	if !validContactLastSeen(lastSeen, now) {
		return 0, false
	}
	seconds := now.Unix() - lastSeen.Unix()
	nanos := int64(now.Nanosecond()) - int64(lastSeen.Nanosecond())
	if nanos < 0 {
		seconds--
		nanos += int64(time.Second)
	}
	if seconds > maxMatrixPresenceAgeMillis/1000 {
		return 0, false
	}
	age := seconds*1000 + nanos/int64(time.Millisecond)
	return age, age <= maxMatrixPresenceAgeMillis
}
