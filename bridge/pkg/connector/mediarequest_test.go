package connector

import (
	"testing"
	"time"
)

func TestNextMediaRequestTime(t *testing.T) {
	for _, tc := range []struct {
		name, zone, now, want string
	}{
		{"local date ahead", "Asia/Tokyo", "2026-01-01T16:00:00Z", "2026-01-02T03:00:00+09:00"},
		{"local date behind", "America/Los_Angeles", "2026-01-02T00:30:00Z", "2026-01-02T03:00:00-08:00"},
		{"spring clock change", "Europe/Zurich", "2026-03-28T03:00:00+01:00", "2026-03-29T03:00:00+02:00"},
		{"autumn clock change", "Europe/Zurich", "2026-10-24T03:00:00+02:00", "2026-10-25T03:00:00+01:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			zone, err := time.LoadLocation(tc.zone)
			if err != nil {
				t.Fatal(err)
			}
			now, err := time.Parse(time.RFC3339, tc.now)
			if err != nil {
				t.Fatal(err)
			}
			got := nextMediaRequestTime(now, zone, 180).Format(time.RFC3339)
			if got != tc.want {
				t.Fatalf("next media request = %s, want %s", got, tc.want)
			}
		})
	}
}
