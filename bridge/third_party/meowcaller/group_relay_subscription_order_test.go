package meowcaller

import "testing"

func TestGroupRelaySubscriptionOrder(t *testing.T) {
	var s groupRelaySubscriptionOrder
	if !s.accepts(0, 0) {
		t.Fatal("initial allocation refused")
	}
	s.commit(4, 7)
	for _, tc := range []struct {
		name          string
		relay, roster uint32
		want          bool
	}{
		{"duplicate", 4, 7, false},
		{"roster only", 4, 8, true},
		{"credential only", 5, 7, true},
		{"both", 5, 8, true},
		{"stale credentials", 3, 8, false},
		{"stale roster", 5, 6, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := s.accepts(tc.relay, tc.roster); got != tc.want {
				t.Fatalf("accepts = %v, want %v", got, tc.want)
			}
		})
	}
	before := s
	if !s.accepts(4, 8) || s != before {
		t.Fatal("uncommitted send changed the subscription watermark")
	}
	s.commit(4, 8)
	if s.accepts(4, 7) || s.accepts(4, 8) || !s.accepts(4, 9) {
		t.Fatal("incorrect roster watermark after commit")
	}
}

func TestGroupRelaySubscriptionCompletion(t *testing.T) {
	var s groupRelaySubscriptionOrder
	s.commit(4, 7)
	for _, tc := range []struct {
		name          string
		relay, roster uint32
		before, after []uint32
		want          bool
	}{
		{"strict addition", 4, 7, []uint32{1}, []uint32{2, 1}, true},
		{"first PID", 4, 7, nil, []uint32{0}, true},
		{"duplicate", 4, 7, []uint32{1}, []uint32{1}, false},
		{"replacement", 4, 7, []uint32{1}, []uint32{2, 3}, false},
		{"duplicate PID", 4, 7, []uint32{1}, []uint32{1, 2, 2}, false},
		{"stale relay", 3, 7, []uint32{1}, []uint32{1, 2}, false},
		{"stale roster", 4, 6, []uint32{1}, []uint32{1, 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := s.acceptsCompletion(tc.relay, tc.roster, tc.before, tc.after); got != tc.want {
				t.Fatalf("completion = %v, want %v", got, tc.want)
			}
		})
	}
}
