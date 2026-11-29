package connector

import "testing"

func TestFormatDMProfileTopic(t *testing.T) {
	for _, tc := range []struct{ about, phone, want string }{
		{"Available", "+41791234567", "Available\n\n\n\n+41791234567"},
		{"  Available  ", "", "Available"},
		{"", "+41791234567", "+41791234567"},
		{"  ", "", "WhatsApp private chat"},
		{"First line\nSecond line", "+1234", "First line\nSecond line\n\n\n\n+1234"},
	} {
		if got := formatDMProfileTopic(tc.about, tc.phone); got != tc.want {
			t.Errorf("formatDMProfileTopic(%q, %q) = %q, want %q", tc.about, tc.phone, got, tc.want)
		}
	}
}

func TestCanReplaceDMProfileTopic(t *testing.T) {
	for _, tc := range []struct {
		current, managed string
		want             bool
	}{
		{"WhatsApp private chat", "", true},
		{"Old About", "Old About", true},
		{"Custom topic", "Old About", false},
		{"", "", false},
		{"Custom topic", "", false},
	} {
		if got := canReplaceDMProfileTopic(tc.current, tc.managed); got != tc.want {
			t.Errorf("canReplaceDMProfileTopic(%q, %q) = %v, want %v", tc.current, tc.managed, got, tc.want)
		}
	}
}
