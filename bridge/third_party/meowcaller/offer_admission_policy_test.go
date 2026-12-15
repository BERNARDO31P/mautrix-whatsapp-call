package meowcaller

import "testing"

func TestOfferQueueAgeStale(t *testing.T) {
	for value, want := range map[string]bool{"": false, "0": false, "29": false, "30": true, "31": true, "177": true, "999999999": true, "1000000000": false, "1766847151": false, "4294967296": false, "-1": false, "junk": false} {
		if got := offerQueueAgeStale(value); got != want {
			t.Errorf("queue age %q: got %v, want %v", value, got, want)
		}
	}
}

func TestOfferErrorAckType(t *testing.T) {
	for value, want := range map[string]bool{"": true, "offer": true, "error": true, "reject": true, "nack": true, "accept": false, "preaccept": false, "terminate": false, "mute_v2": false, "video": false, "transport": false, "other": false} {
		if got := offerErrorAckType(value); got != want {
			t.Errorf("ack type %q: got %v, want %v", value, got, want)
		}
	}
}
