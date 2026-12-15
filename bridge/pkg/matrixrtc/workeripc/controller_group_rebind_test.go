//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
)

func TestControllerGroupRebindPreservesOriginalHumanJoinAndKeys(t *testing.T) {
	verified := admission.DeviceProof{User: "@human:test", Device: "H", SigningKey: [32]byte{1}, IdentityKey: [32]byte{2}, Confirmed: true}
	old := AdmittedGoMedia{Peers: []mediakey.Binding{{User: verified.User, Device: verified.Device, Member: "human-member", LegacyJoinedMS: 123}},
		devices: []admission.DeviceProof{verified}}
	exact := admission.GroupMember{Peer: admission.Peer{User: verified.User, Device: verified.Device, Member: "human-member", JoinMS: 123}, Device: verified}
	group := admission.MediaSnapshot{Peers: []admission.GroupMember{exact, {Peer: admission.Peer{User: "@child:test", Device: "C", Member: "child"}}}}
	if !originalHumanRemains(group, old) {
		t.Fatal("exact prior human was not retained")
	}
	for _, mutate := range []func(*admission.GroupMember){
		func(p *admission.GroupMember) { p.Device.IdentityKey[0]++ },
		func(p *admission.GroupMember) { p.Peer.JoinMS++ },
		func(p *admission.GroupMember) { p.Peer.Member = "replacement" },
		func(p *admission.GroupMember) { p.Peer.Device = "not-the-same" },
	} {
		group.Peers[0] = exact
		mutate(&group.Peers[0])
		if originalHumanRemains(group, old) {
			t.Fatal("old controller scope authorized a replacement")
		}
	}
	group.Peers = []admission.GroupMember{exact}
	if originalHumanRemains(group, old) {
		t.Fatal("single-user pair accepted as an independent group topology")
	}
}
