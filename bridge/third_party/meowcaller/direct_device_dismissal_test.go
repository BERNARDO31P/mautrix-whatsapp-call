package meowcaller

import (
	"go.mau.fi/whatsmeow/types"
	"testing"
)

func TestOtherRungDevicesExactIdentity(t *testing.T) {
	a := types.NewJID("123", types.HiddenUserServer)
	b, c := a, a
	b.Device, c.Device = 2, 3
	unknown := a
	unknown.Device = 9
	pn := types.NewJID("123", types.DefaultUserServer)
	for _, tc := range []struct {
		name     string
		answerer types.JID
		known    bool
		count    int
	}{
		{"exact", b, true, 2}, {"primary", a, true, 2}, {"unknown-device", unknown, false, 0}, {"unknown-identity-space", types.NewJID("456", types.DefaultUserServer), false, 0}, {"known-other-space", pn, true, 0}, {"empty", types.JID{}, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, known := otherRungDevices([]types.JID{a, b, c, c, pn}, tc.answerer)
			if known != tc.known || len(got) != tc.count {
				t.Fatalf("known=%v others=%v", known, got)
			}
			for _, dev := range got {
				if dev == tc.answerer || dev.ToNonAD() != tc.answerer.ToNonAD() {
					t.Fatal("invalid sibling")
				}
			}
		})
	}
}

func TestDeviceOnlyRejectionPolicy(t *testing.T) {
	for _, reason := range []string{"busy", "enc", "", "declined", "uncallable"} {
		if deviceOnlyRejection(reason) != (reason == "busy" || reason == "enc") {
			t.Fatalf("unexpected handling of %q", reason)
		}
	}
}
