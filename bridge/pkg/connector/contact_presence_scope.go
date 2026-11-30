package connector

import "time"

// A contact observation is private to the authenticated viewer, linked login and ghost.
type contactPresenceScope struct {
	viewer string
	login  string
	ghost  string
}

func (s contactPresenceScope) valid() bool {
	return s.viewer != "" && s.login != "" && s.ghost != "" && s.viewer != s.ghost
}

type contactPresenceObservation struct {
	online   bool
	lastSeen time.Time // zero means not supplied; never synthesize it
	observed time.Time
}

func validContactLastSeen(lastSeen, now time.Time) bool {
	if lastSeen.IsZero() || now.IsZero() {
		return false
	}
	seenSec, nowSec := lastSeen.Unix(), now.Unix()
	return seenSec > 0 && (seenSec < nowSec || (seenSec == nowSec && lastSeen.Nanosecond() <= now.Nanosecond()))
}
