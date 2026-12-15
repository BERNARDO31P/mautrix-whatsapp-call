//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"slices"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
)

func TestIndependentGroupControllerTransportKeepsTheExactOriginalKeyAudience(t *testing.T) {
	proved := AdmittedGoMedia{
		Scope: &mediakey.Scope{}, Local: mediakey.Binding{User: "@controller:example.invalid"},
		Generation: [16]byte{4},
		Peers:      []mediakey.Binding{{User: "@human:example.invalid"}, {User: "@child:example.invalid"}},
		devices:    []admission.DeviceProof{{Device: "H"}, {Device: "C"}},
	}
	a := groupControllerRecovery{original: proved}
	if !a.matches(proved) {
		t.Fatal("exact controller scope and complete group audience rejected")
	}
	for _, alter := range []func(*AdmittedGoMedia){
		func(m *AdmittedGoMedia) { m.Scope = &mediakey.Scope{} },
		func(m *AdmittedGoMedia) { m.Generation[0]++ },
		func(m *AdmittedGoMedia) { m.Local.User = "@another:example.invalid" },
		func(m *AdmittedGoMedia) { m.Peers = m.Peers[:1]; m.devices = m.devices[:1] },
		func(m *AdmittedGoMedia) { m.Peers[1].User = "@unknown:example.invalid" },
		func(m *AdmittedGoMedia) { m.devices[1].SigningKey[0]++ },
		func(m *AdmittedGoMedia) { m.Peers[1], m.Peers[0] = m.Peers[0], m.Peers[1] },
	} {
		modified := proved
		modified.Peers = slices.Clone(proved.Peers)
		modified.devices = slices.Clone(proved.devices)
		alter(&modified)
		if a.matches(modified) {
			t.Fatal("changed membership, scope, device, or key order enabled recovery")
		}
	}
}
