//go:build livekit_pinned

package sfuroom

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

type responseFixture func(*http.Request) (*http.Response, error)

func (f responseFixture) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type connectionFixture struct {
	wanted     binding
	closeCount atomic.Int32
	afterJoin  func()
}

func (c *connectionFixture) Join(_ context.Context, url, token string) error {
	if url != "wss://focus.example.invalid/livekit/sfu" || token != "fixture-room-token" {
		return errors.New("not pinned")
	}
	if c.afterJoin != nil {
		c.afterJoin()
	}
	return nil
}
func (c *connectionFixture) Binding() binding { return c.wanted }
func (c *connectionFixture) Disconnect()      { c.closeCount.Add(1) }

func permitFixture(t *testing.T) (focus.JoinPermit, *focus.TokenLease, binding) {
	return permitFixtureForMember(t, "fresh-join")
}

func permitFixtureForMember(t *testing.T, member string) (focus.JoinPermit, *focus.TokenLease, binding) {
	t.Helper()
	policy, err := focus.NewLocalPolicy("focus.example.invalid")
	if err != nil {
		t.Fatal(err)
	}
	auth, err := focus.NewAuthorization("https://matrix.example.invalid", "fixture-matrix-access", policy, responseFixture(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/_matrix/client/v1/rtc/livekit/get_token" {
			t.Fatal("unexpected authorization route")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"jwt":"fixture-room-token"}`))}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	owner := focus.Owner{User: "@owner:matrix.example.invalid", Device: "DEVICE", Room: "!room:matrix.example.invalid", Slot: "m.call#room", Member: member}
	lease, err := focus.NewTokenLease(owner, policy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lease.Close)
	ticket, err := lease.Begin(owner, focus.Target{Flow: focus.MSC4195, URL: "wss://focus.example.invalid/livekit/sfu", ServerName: "focus.example.invalid"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = lease.Fetch(context.Background(), ticket, false, auth, focus.Features{StableMSC4195: true}); err != nil {
		t.Fatal(err)
	}
	permit, err := lease.RoomPermit(ticket)
	if err != nil {
		t.Fatal(err)
	}
	wanted, err := expectedIdentity(owner, focus.MSC4195)
	if err != nil {
		t.Fatal(err)
	}
	return permit, lease, wanted
}

func TestConnectingRoomDiscardsWrongSFUAliasOrRetiredTokenLease(t *testing.T) {
	for _, why := range []string{"alias", "lease"} {
		t.Run(why, func(t *testing.T) {
			p, lease, wanted := permitFixture(t)
			c := &connectionFixture{wanted: wanted}
			if why == "alias" {
				c.wanted.room = "wrong"
			} else {
				c.afterJoin = lease.Close
			}
			room, err := connectRoom(context.Background(), p, func() bool { return true }, func(func(bool), *egressGate) roomConnection { return c })
			if room != nil || !errors.Is(err, ErrRoomBinding) || c.closeCount.Load() != 1 {
				t.Fatal("room escaped an unverified installation")
			}
		})
	}
}

func TestVerifiedRoomStopsWhenSDKOrCallOwnerRetires(t *testing.T) {
	for _, why := range []string{"sdk", "lifetime"} {
		t.Run(why, func(t *testing.T) {
			p, _, wanted := permitFixture(t)
			c := &connectionFixture{wanted: wanted}
			life, cancel := context.WithCancel(context.Background())
			defer cancel()
			var revoked func(bool)
			r, err := connectRoom(life, p, func() bool { return true }, func(f func(bool), _ *egressGate) roomConnection { revoked = f; return c })
			if err != nil || !r.Usable() {
				t.Fatal("verified room not installed")
			}
			if why == "sdk" {
				revoked(false)
			} else {
				cancel()
			}
			if r.Usable() {
				t.Fatal("obsolete room was still admitted")
			}
			deadline := time.Now().Add(time.Second)
			for c.closeCount.Load() == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if c.closeCount.Load() != 1 {
				t.Fatal("obsolete room did not disconnect")
			}
			r.Close()
			if c.closeCount.Load() != 1 {
				t.Fatal("room disconnected twice")
			}
		})
	}
}

func TestTransportLossPermanentlyRetiresMediaWithoutLosingMatrixWitness(t *testing.T) {
	for _, why := range []string{"matrix", "lease", "terminal", "close"} {
		t.Run(why, func(t *testing.T) {
			permit, lease, wanted := permitFixture(t)
			life, stop := context.WithCancel(context.Background())
			defer stop()
			var retire func(bool)
			var current atomic.Bool
			current.Store(true)
			c := &connectionFixture{wanted: wanted}
			r, e := connectRoom(life, permit, current.Load, func(f func(bool), _ *egressGate) roomConnection {
				retire = f
				return c
			})
			if e != nil || r.RecoveryEligible() {
				t.Fatal("a healthy transport cannot be replaced", e)
			}
			retire(true)
			if r.Usable() || !r.RecoveryEligible() {
				t.Fatal("transport loss did not separate media permission from Matrix admission")
			}
			deadline := time.Now().Add(time.Second)
			for c.closeCount.Load() == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if c.closeCount.Load() != 1 || !r.RecoveryEligible() {
				t.Fatal("automatic disconnect destroyed the witness or left the old transport open")
			}
			switch why {
			case "matrix":
				current.Store(false)
			case "lease":
				lease.Close()
			case "terminal":
				retire(false)
			case "close":
				r.Close()
			}
			retire(true) // stale SDK callback is not new authority
			if r.Usable() || r.RecoveryEligible() {
				t.Fatal("retired authorization accepted a stale transport callback")
			}
		})
	}
}

func TestReplacementRequiresFreshLeaseAndExactAliasWithoutOldEgress(t *testing.T) {
	for _, fixture := range []string{"accepted", "wrong-room", "revoked", "task-expired"} {
		t.Run(fixture, func(t *testing.T) {
			firstPermit, _, wanted := permitFixture(t)
			newPermit, _, _ := permitFixture(t)
			otherMember, _, _ := permitFixtureForMember(t, "different-member")
			life, cancel := context.WithCancel(context.Background())
			defer cancel()
			task, endTask := context.WithCancel(context.Background())
			defer endTask()
			var current atomic.Bool
			current.Store(true)
			var retire func(bool)
			old := &connectionFixture{wanted: wanted}
			r, e := connectRoom(life, firstPermit, current.Load, func(f func(bool), _ *egressGate) roomConnection {
				retire = f
				return old
			})
			if e != nil {
				t.Fatal(e)
			}
			retire(true)
			nextConn := &connectionFixture{wanted: wanted}
			nextFactory := func(_ func(bool), egress *egressGate) roomConnection {
				if egress == r.egress || old.closeCount.Load() != 1 || r.Usable() {
					t.Fatal("replacement reused the old transport or raced its disconnect")
				}
				return nextConn
			}
			for _, rejected := range []focus.JoinPermit{firstPermit, otherMember} {
				if candidate, err := r.prepareReplacement(task, rejected, current.Load, nextFactory); err == nil || candidate != nil {
					t.Fatal("a reused lease or different Matrix member was accepted")
				}
			}
			switch fixture {
			case "wrong-room":
				nextConn.wanted.room = "other-room"
			case "revoked":
				nextConn.afterJoin = func() { current.Store(false) }
			case "task-expired":
				nextConn.afterJoin = endTask
			}
			next, e := r.prepareReplacement(task, newPermit, current.Load, nextFactory)
			if fixture != "accepted" {
				if e == nil || next != nil || nextConn.closeCount.Load() != 1 {
					t.Fatal("unverified replacement was not discarded")
				}
				return
			}
			if e != nil || next == nil || !next.Usable() || r.Usable() || r.egress == next.egress {
				t.Fatal("fresh, exact room was not installed with distinct egress", e)
			}
			defer next.Close()
			endTask()
			if !next.Usable() {
				t.Fatal("ending the handshake task stopped the successfully replaced room")
			}
			cancel()
			if next.Usable() {
				t.Fatal("replacement outlived the Matrix membership lifetime")
			}
		})
	}
}
