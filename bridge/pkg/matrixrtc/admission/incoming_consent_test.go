package admission

import (
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

func TestIncomingInviteAcceptsOnlyFreshAuthenticatedJoinOfTargetedSlot(t *testing.T) {
	for _, tc := range []struct {
		name, device string
		old, swap    bool
	}{
		{"expected", "A", false, false}, {"pasted old join", "A", true, false}, {"wrong device", "X", false, false}, {"early replacement", "A", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := config(membership.MSC)
			c.Incoming, c.RemoteDevice, c.ApprovedIncomingDevice = true, "", "A"
			g, e := New(c)
			if e != nil {
				t.Fatal(e)
			}
			local := Peer{bridge, "G", "only-owner", 0}
			ownProof := DeviceProof{User: bridge, Device: "G", SigningKey: [32]byte{17}, IdentityKey: [32]byte{18}, Confirmed: true}
			self := actor(bridge, "G", local.Member, 0, membership.Decrypted)
			if e = g.Observe(view(1, []membership.Candidate{self}, nil)); e != nil {
				t.Fatal(e)
			}
			p, e := g.BeginOwnedRing(local, alice)
			if e != nil {
				t.Fatal(e)
			}
			if (RingInvite{}).Current() {
				t.Fatal("empty invite was current")
			}
			i, e := p.Acknowledge("$exact-matrix-receipt")
			if e != nil || i.Event() != "$exact-matrix-receipt" {
				t.Fatal(e)
			}
			if _, e = i.AcceptingJoin(); !errors.Is(e, ErrNoLiveViews) {
				t.Fatal("empty post-invite slot counted as accept")
			}
			human := actor(alice, tc.device, invite.JoinID, 0, membership.Decrypted)
			human.ObservedAtMS = uint64(time.Now().UnixMilli())
			if tc.old {
				human.ObservedAtMS = uint64(time.Now().Add(-time.Minute).UnixMilli())
			}
			if e = g.Observe(view(2, []membership.Candidate{self, human}, nil)); e != nil {
				t.Fatal(e)
			}
			if tc.swap {
				replacement := human
				replacement.MemberID = "parallel-join"
				if e = g.Observe(view(3, []membership.Candidate{self, replacement}, nil)); e != nil {
					t.Fatal(e)
				}
				if e = g.Observe(view(4, []membership.Candidate{self, human}, nil)); e != nil {
					t.Fatal(e)
				}
			}
			accepted, e := i.AcceptingJoin()
			if tc.old || tc.swap || tc.device != "A" {
				if e == nil || accepted.Current() {
					t.Fatal("unverified post-ring state promoted", e)
				}
				return
			}
			if e != nil || !accepted.Current() {
				t.Fatal(e)
			}
			media, e := accepted.PinMedia(ownProof, proof)
			if e != nil || !media.Live() {
				t.Fatal(e)
			}
			if e = g.Observe(view(3, []membership.Candidate{self}, nil)); !errors.Is(e, ErrTopology) || accepted.Current() || media.Live() {
				t.Fatal("left participant kept acceptance or media", e)
			}
		})
	}
}

func TestIncomingApprovedDeviceSetPinsExactlyOneJoinAndDoesNotRetarget(t *testing.T) {
	approved := []string{"A", "B"}
	c := config(membership.MSC)
	c.Incoming, c.RemoteDevice, c.ApprovedIncomingDevices = true, "", approved
	g, e := New(c)
	if e != nil {
		t.Fatal(e)
	}
	approved[1] = "ATTACKER" // the caller cannot rewrite admitted choices
	local := Peer{bridge, "G", "only-owner", 0}
	owner := actor(bridge, "G", local.Member, 0, membership.Decrypted)
	if e = g.Observe(view(1, []membership.Candidate{owner}, nil)); e != nil {
		t.Fatal(e)
	}
	permit, e := g.BeginOwnedRing(local, alice)
	if e != nil {
		t.Fatal(e)
	}
	invite, e := permit.Acknowledge("$exact-matrix-receipt")
	if e != nil {
		t.Fatal(e)
	}
	human := actor(alice, "B", "second-approved", 0, membership.Decrypted)
	human.ObservedAtMS = uint64(time.Now().UnixMilli())
	if e = g.Observe(view(2, []membership.Candidate{owner, human}, nil)); e != nil {
		t.Fatal(e)
	}
	accepted, e := invite.AcceptingJoin()
	if e != nil || accepted.Peer().Device != "B" || !accepted.Current() {
		t.Fatal("other explicitly approved Matrix device could not answer:", e)
	}
	human.Device = "A"
	_ = g.Observe(view(3, []membership.Candidate{owner, human}, nil))
	if accepted.Current() {
		t.Fatal("accepted device was silently retargeted after answer")
	}
}
