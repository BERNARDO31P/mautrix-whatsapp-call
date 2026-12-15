//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"errors"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
)

func TestDeviceKeyRoutesNeverGuessRoomAndOnlyAcknowledgeIrreversibleRetirement(t *testing.T) {
	d := NewGoDeviceKeyRoutes()
	defer d.Close()
	ctx := context.Background()
	local := mediakey.Binding{Room: "!room:example.org", Slot: "m.call#room", User: "@ghost:example.org", Device: "G", Member: "ghost", Format: membership.MSC, DeviceKind: membership.Decrypted, JoinEpoch: 1}
	peer := local
	peer.User, peer.Device, peer.Member, peer.JoinEpoch = "@human:example.org", "H", "human", 2
	device := admission.DeviceProof{User: peer.User, Device: peer.Device, SigningKey: [32]byte{1}, IdentityKey: [32]byte{2}, Confirmed: true}
	address, _ := addressFor(device)
	permit := prepared.RoomKeyPermit{Sender: device, Room: "!room:example.org", Current: func() bool { return true }}
	closeRoom, err := d.RegisterRoom(permit)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRoom()
	other := permit
	other.Room = "!different:example.org"
	if _, err = d.RegisterRoom(other); !errors.Is(err, ErrKeyRoute) {
		t.Fatal("accepted ambiguous Olm route", err)
	}
	baseline, err := d.Resolve(ctx, address.user, address.curve)
	if err != nil || baseline.Media != nil || baseline.Room != permit.Room {
		t.Fatal(err)
	}
	scope, err := mediakey.NewScope(local, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Close()
	if err = scope.AdmitPeer(peer); err != nil {
		t.Fatal(err)
	}
	transport, matrix := true, true
	m := AdmittedGoMedia{Scope: scope, Local: local, Peers: []mediakey.Binding{peer}, Generation: [16]byte{42},
		Current:         func() bool { return transport && matrix },
		receiverCurrent: func() bool { return matrix },
		devices:         []admission.DeviceProof{device}}
	if d.Retired(m.Generation) {
		t.Fatal("unknown generation claimed retired")
	}
	release, err := d.RegisterMedia(m)
	if err != nil {
		t.Fatal(err)
	}
	p, err := d.Resolve(ctx, address.user, address.curve)
	if err != nil || p.Media == nil || !p.Media.Current() || p.Media.Binding != peer || p.Media.Sequence != 1 {
		t.Fatal("missing exact media permit", err)
	}
	repeat, err := d.Resolve(ctx, address.user, address.curve)
	if err != nil || repeat.Media.Sequence != 2 {
		t.Fatal("media delivery order not assigned", err)
	}
	transport = false
	if m.Current() || !repeat.Media.Current() {
		t.Fatal("the receive-key proof revived an old transport or dropped authorized incoming keys")
	}
	matrix = false
	if repeat.Media.Current() {
		t.Fatal("a lost Matrix proof still admitted receive keys")
	}
	transport, matrix = true, true
	release()
	if p.Media.Current() || !p.Current() || scope.PeerCurrent(peer) || !d.Retired(m.Generation) {
		t.Fatal("media retirement was not isolated, final, or safe")
	}
	noMedia, err := d.Resolve(ctx, address.user, address.curve)
	if err != nil || noMedia.Media != nil || !noMedia.Current() {
		t.Fatal("retirement broke surviving joined-room keys", err)
	}
	if _, err = d.RegisterMedia(m); !errors.Is(err, ErrKeyRoute) {
		t.Fatal("retired nonce reused", err)
	}
	closeRoom()
	if noMedia.Current() {
		t.Fatal("released room proof still valid")
	}
}
