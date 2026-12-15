//go:build livekit_pinned

package sfuroom

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

type failedReplacement struct {
	connectionFixture
	err error
}

func (c *failedReplacement) Join(context.Context, string, string) error { return c.err }

func interruptedRoom(t *testing.T, authority func() bool) (*Room, *connectionFixture, binding) {
	t.Helper()
	p, _, exact := permitFixture(t)
	owner, end := context.WithCancel(context.Background())
	t.Cleanup(end)
	old := &connectionFixture{wanted: exact}
	var interrupted func(bool)
	r, err := connectRoom(owner, p, authority, func(stop func(bool), _ *egressGate) roomConnection {
		interrupted = stop
		return old
	})
	if err != nil {
		t.Fatal(err)
	}
	interrupted(true)
	t.Cleanup(r.Close)
	return r, old, exact
}

func TestDirectRecoveryRetriesBeforeReturningOneExactUnpublishedTransport(t *testing.T) {
	r, old, exact := interruptedRoom(t, func() bool { return true })
	task, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()
	var leases []*focus.TokenLease
	var permits []focus.JoinPermit
	var failed []*failedReplacement
	count, joins, waits := 0, 0, 0
	issue := func(context.Context) (focus.JoinPermit, *focus.TokenLease, error) {
		count++
		if count == 1 {
			return focus.JoinPermit{}, nil, &focus.HTTPFailure{Status: http.StatusServiceUnavailable}
		}
		p, l, _ := permitFixture(t)
		leases, permits = append(leases, l), append(permits, p)
		return p, l, nil
	}
	factory := func(_ func(bool), gate *egressGate) roomConnection {
		joins++
		if gate == r.egress || old.closeCount.Load() != 1 || r.Usable() {
			t.Fatal("retry crossed old transport ownership")
		}
		if joins <= 2 {
			c := &failedReplacement{err: syscall.ECONNREFUSED}
			failed = append(failed, c)
			return c
		}
		return &connectionFixture{wanted: exact}
	}
	wait := func(_ context.Context, delay time.Duration) bool {
		if delay != (250*time.Millisecond)<<waits {
			t.Fatalf("unexpected backoff %v", delay)
		}
		waits++
		return true
	}
	room, lease, err := r.retryReplacement(task, issue, func() bool { return true }, factory, wait)
	if err != nil || room == nil || lease == nil || !room.Usable() || len(room.published) != 0 || len(room.subscribed) != 0 ||
		count != 4 || joins != 3 || waits != 3 || lease != leases[2] {
		t.Fatalf("unpublished recovery failed: permit=%d joins=%d waits=%d err=%v", count, joins, waits, err)
	}
	defer room.Close()
	defer lease.Close()
	for i, c := range failed {
		if c.closeCount.Load() != 1 || permits[i].Current() {
			t.Fatal("failed attempt kept a socket or permit alive")
		}
	}
	if second, _, e := r.retryReplacement(task, issue, func() bool { return true }, factory, wait); e == nil || second != nil || count != 4 {
		t.Fatal("an already used transport witness started a second operation")
	}
	done()
	r.Close()
	if !room.Usable() {
		t.Fatal("successful candidate inherited the retry context or retired transport")
	}
}

func TestRecoveryNeverRetriesPolicyFailureOrLostMatrixAdmission(t *testing.T) {
	for _, scenario := range []string{"denied", "wrong-alias", "revoked", "canceled", "opaque-join"} {
		t.Run(scenario, func(t *testing.T) {
			var allow atomic.Bool
			allow.Store(true)
			r, _, exact := interruptedRoom(t, allow.Load)
			task, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			calls, waits, dials := 0, 0, 0
			var permit focus.JoinPermit
			issue := func(context.Context) (focus.JoinPermit, *focus.TokenLease, error) {
				calls++
				if scenario == "denied" {
					return focus.JoinPermit{}, nil, &focus.HTTPFailure{Status: http.StatusForbidden}
				}
				p, l, _ := permitFixture(t)
				permit = p
				return p, l, nil
			}
			factory := func(func(bool), *egressGate) roomConnection {
				dials++
				switch scenario {
				case "wrong-alias":
					return &connectionFixture{wanted: binding{room: "incorrect", participant: exact.participant}}
				case "opaque-join":
					return &failedReplacement{err: errors.New("unexpected response")}
				}
				return &failedReplacement{err: syscall.ECONNRESET}
			}
			wait := func(context.Context, time.Duration) bool {
				waits++
				switch scenario {
				case "revoked":
					allow.Store(false)
				case "canceled":
					stop()
				default:
					t.Fatal("policy error was retried")
				}
				return true
			}
			got, lease, err := r.retryReplacement(task, issue, allow.Load, factory, wait)
			if err == nil || got != nil || lease != nil || calls != 1 || dials > 1 || waits > 1 || permit.Current() {
				t.Fatalf("obsolete or terminal retry escaped: calls=%d dials=%d waits=%d err=%v", calls, dials, waits, err)
			}
		})
	}
}

func TestRepeatedInterruptedTransportsUseFreshWitnessesUnderOriginalMembership(t *testing.T) {
	var matrix atomic.Bool
	matrix.Store(true)
	first, old, exact := interruptedRoom(t, matrix.Load)
	current := first
	var retiredLease *focus.TokenLease
	retiredTransport := old
	for round := 0; round < 2; round++ {
		task, stop := context.WithTimeout(context.Background(), time.Minute)
		var interrupt func(bool)
		joined := &connectionFixture{wanted: exact}
		issue := func(context.Context) (focus.JoinPermit, *focus.TokenLease, error) {
			p, l, _ := permitFixture(t)
			return p, l, nil
		}
		past := current
		next, lease, err := past.retryReplacement(task, issue, matrix.Load, func(stopped func(bool), gate *egressGate) roomConnection {
			interrupt = stopped
			if retiredTransport.closeCount.Load() != 1 || past.egress == gate || past.Usable() {
				t.Fatal("a retired physical generation can still act")
			}
			return joined
		}, waitReplacement)
		stop()
		if err != nil || next == nil || !next.Usable() || interrupt == nil || len(next.published) != 0 {
			t.Fatalf("round %d did not produce a fresh usable unpublished room: %v", round, err)
		}
		t.Cleanup(next.Close)
		t.Cleanup(lease.Close)
		past.Close()
		if retiredLease != nil {
			retiredLease.Close()
		}
		if !next.Usable() || past.Usable() {
			t.Fatal("replacement inherited the previous transport or the expired setup")
		}
		current, retiredLease, retiredTransport = next, lease, joined
		if round == 0 {
			interrupt(true)
		}
	}
	matrix.Store(false)
	if current.Usable() || current.RecoveryEligible() {
		t.Fatal("successive reconnection lost original Matrix authority")
	}
}

func TestLegacyReceiveAliasRetryCannotSwitchToModernTokenNamespace(t *testing.T) {
	policy, err := focus.NewLocalPolicy("focus.example.invalid")
	if err != nil {
		t.Fatal(err)
	}
	owner := focus.Owner{User: "@owner:matrix.example.invalid", Device: "DEVICE", Room: "!room:matrix.example.invalid", Slot: "m.call#room", Member: "fresh-join"}
	legacy := focus.Target{Flow: focus.LegacyOpenID, URL: "https://focus.example.invalid/livekit/jwt"}
	auth, err := focus.NewAuthorization("https://matrix.example.invalid", "fixture-matrix-access", policy, responseFixture(func(req *http.Request) (*http.Response, error) {
		var reply string
		switch req.URL.Path {
		case "/_matrix/client/v3/user/@owner:matrix.example.invalid/openid/request_token":
			reply = `{"access_token":"fixture-openid","token_type":"Bearer","matrix_server_name":"matrix.example.invalid","expires_in":60}`
		case "/livekit/jwt/sfu/get":
			if req.Header.Get("Authorization") != "" {
				t.Fatal("homeserver token crossed into the focus request")
			}
			reply = `{"url":"wss://focus.example.invalid/livekit/sfu","jwt":"fixture-room-token"}`
		default:
			t.Fatalf("legacy alias used an unapproved route: %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(reply))}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	permit := func(ctx context.Context) (focus.JoinPermit, *focus.TokenLease, error) {
		l, e := focus.NewTokenLease(owner, policy)
		if e != nil {
			return focus.JoinPermit{}, nil, e
		}
		t.Cleanup(l.Close)
		ticket, e := l.Begin(owner, legacy)
		if e != nil {
			return focus.JoinPermit{}, l, e
		}
		if _, e = l.Fetch(ctx, ticket, false, auth, focus.Features{}); e != nil {
			return focus.JoinPermit{}, l, e
		}
		p, e := l.RoomPermit(ticket)
		return p, l, e
	}
	wanted, err := expectedIdentity(owner, focus.LegacyOpenID)
	if err != nil {
		t.Fatal(err)
	}
	for _, replaceWithModern := range []bool{false, true} {
		p, l, err := permit(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var interrupt func(bool)
		old, err := connectRoom(context.Background(), p, func() bool { return true }, func(stop func(bool), _ *egressGate) roomConnection {
			interrupt = stop
			return &connectionFixture{wanted: wanted}
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(old.Close)
		interrupt(true)
		task, stop := context.WithTimeout(context.Background(), time.Second)
		issue := permit
		if replaceWithModern {
			issue = func(context.Context) (focus.JoinPermit, *focus.TokenLease, error) {
				p, l, _ := permitFixture(t)
				return p, l, nil
			}
		}
		dials := 0
		next, lease, err := old.retryReplacement(task, issue, func() bool { return true }, func(func(bool), *egressGate) roomConnection {
			dials++
			return &connectionFixture{wanted: wanted}
		}, waitReplacement)
		stop()
		old.Close()
		l.Close()
		if replaceWithModern {
			if next != nil || err == nil || dials != 0 {
				t.Fatalf("modern token entered the legacy receive alias: %v", err)
			}
			continue
		}
		if err != nil || next == nil || !next.Usable() || lease == nil || dials != 1 {
			t.Fatalf("exact legacy receive alias could not reconnect: %v", err)
		}
		next.Close()
		lease.Close()
	}
}

func TestGroupControllerReplacementPreservesOnlyOriginalOwnedMembershipAfterEpochRetires(t *testing.T) {
	for _, revokeDuringJoin := range []bool{false, true} {
		var membership, epoch atomic.Bool
		membership.Store(true)
		epoch.Store(true)
		old, _, exact := interruptedRoom(t, membership.Load)
		task, stop := context.WithTimeout(context.Background(), time.Second)
		issue := func(context.Context) (focus.JoinPermit, *focus.TokenLease, error) {
			p, l, _ := permitFixture(t)
			return p, l, nil
		}
		next, lease, err := old.retryBoundReplacement(task, issue, epoch.Load,
			func(_ func(bool), _ *egressGate) roomConnection {
				if revokeDuringJoin {
					epoch.Store(false)
				}
				return &connectionFixture{wanted: exact}
			}, waitReplacement, true)
		stop()
		if revokeDuringJoin {
			if err == nil || next != nil || lease != nil {
				t.Fatal("controller installing under retired group epoch retained a candidate")
			}
			continue
		}
		if err != nil || next == nil || lease == nil || !next.Usable() || len(next.published) != 0 {
			t.Fatalf("controller replacement was not a fresh unpublished room: %v", err)
		}
		t.Cleanup(next.Close)
		t.Cleanup(lease.Close)
		epoch.Store(false)
		if !next.Usable() || len(next.published) != 0 {
			t.Fatal("retiring one group epoch closed the original owned unpublished transport")
		}
		membership.Store(false)
		if next.Usable() || next.RecoveryEligible() {
			t.Fatal("physical owner outlived exact Matrix membership")
		}
	}
}
