//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
)

func rotationFixture(t *testing.T, delay time.Duration) (AdmittedGoMedia, mediakey.OutboundEpoch) {
	t.Helper()
	own := mediakey.Binding{Room: "!r:example.org", Slot: "m.call#room", User: "@a:example.org", Device: "A", Member: "a",
		Format: membership.MSC, DeviceKind: membership.Decrypted, JoinEpoch: 1}
	scope, e := mediakey.NewScope(own, delay, nil)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(scope.Close)
	m := AdmittedGoMedia{Scope: scope, Local: own, Current: func() bool { return true }}
	for i, user := range []string{"@b:example.org", "@c:example.org"} {
		peer := own
		peer.User, peer.Device, peer.Member, peer.JoinEpoch = user, user[1:2], user[1:2], uint64(i+2)
		if e = scope.AdmitPeer(peer); e != nil {
			t.Fatal(e)
		}
		m.Peers = append(m.Peers, peer)
		m.devices = append(m.devices, admission.DeviceProof{User: user, Device: peer.Device, Confirmed: true})
	}
	seed, e := scope.PrepareLocal(255, []byte("old sender input for media key sequence test"))
	if e != nil {
		t.Fatal(e)
	}
	if e = scope.MarkDistributed(seed); e != nil {
		t.Fatal(e)
	}
	time.Sleep(delay)
	if e = scope.Activate(seed); e != nil {
		t.Fatal(e)
	}
	old, e := scope.CurrentOutbound()
	if e != nil {
		t.Fatal(e)
	}
	return m, old
}

func TestSenderKeyRotationWrapsOnlyAfterAllRecipientsAndUseDelay(t *testing.T) {
	delay := 20 * time.Millisecond
	m, old := rotationFixture(t, delay)
	var delivered int
	var last time.Time
	e := distributeSenderEpoch(context.Background(), m, 0, delay, true,
		func(_ context.Context, request prepared.MediaKeyDelivery) error {
			if delivered >= len(m.Peers) || request.Remote != m.Peers[delivered] || request.Index != 0 || !request.Current() ||
				!old.Live() || !m.Scope.PendingMaterial(request.Change, request.Index, request.Material) {
				t.Fatal("wrong key delivery target, phase or byte index")
			}
			delivered++
			last = time.Now()
			return nil
		}, func(commit func() error) error {
			if delivered != 2 || !old.Live() || time.Since(last) < delay {
				t.Fatal("outgoing generation retired before both deliveries and media delay")
			}
			e := commit()
			if e != nil || old.Live() {
				t.Fatal("old transport epoch still live after commit", e)
			}
			if e = commit(); e == nil {
				t.Fatal("accepted duplicate cutover")
			}
			return nil
		})
	if e != nil {
		t.Fatal(e)
	}
	current, e := m.Scope.CurrentOutbound()
	if e != nil || !current.Live() || old.Live() {
		t.Fatal(e)
	}
}

func TestFailedSenderDistributionNeverCallsMediaCutover(t *testing.T) {
	m, old := rotationFixture(t, 0)
	denied := errors.New("pinned destination refused delivery")
	delivered := 0
	e := distributeSenderEpoch(context.Background(), m, 0, 0, true, func(context.Context, prepared.MediaKeyDelivery) error {
		delivered++
		if delivered == 2 {
			return denied
		}
		return nil
	}, func(func() error) error {
		t.Fatal("partly delivered key reached activation")
		return nil
	})
	if !errors.Is(e, denied) || delivered != 2 || !old.Live() {
		t.Fatal(e)
	}
}
