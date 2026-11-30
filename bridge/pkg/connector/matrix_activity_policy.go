package connector

import "time"

// An observation belongs to one linked login and connection generation.
// Its time is the original activity time, not the time a queued event ran.
type matrixActivityObservation struct {
	epoch uint64
	at    time.Time
}

func matrixActivityDuration(seconds int) time.Duration {
	if seconds <= 0 {
		return 0
	}
	if seconds > 300 {
		seconds = 300
	}
	return time.Duration(seconds) * time.Second
}

func (o *matrixActivityObservation) until(epoch uint64, now time.Time, duration time.Duration) time.Time {
	if o == nil || duration <= 0 || o.epoch != epoch || o.at.IsZero() || o.at.After(now) || !now.Before(o.at.Add(duration)) {
		return time.Time{}
	}
	return o.at.Add(duration)
}

func (o *matrixActivityObservation) supersedes(previous *matrixActivityObservation) bool {
	return previous == nil || o.epoch > previous.epoch || (o.epoch == previous.epoch && o.at.After(previous.at))
}
