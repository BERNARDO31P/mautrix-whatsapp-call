package focus

import (
	"context"
	"errors"
	"testing"
	"time"
)

var leaseOwner = Owner{User: "@alice:example.invalid", Device: "DEVICE", Room: "!room:example.invalid", Slot: "m.call#room", Member: "fresh-join"}
var modernTarget = Target{Flow: MSC4195, URL: sfuURL, ServerName: focusHost}

func testLease(t *testing.T) *TokenLease {
	t.Helper()
	p, err := NewLocalPolicy(focusHost)
	if err != nil {
		t.Fatal(err)
	}
	l, err := NewTokenLease(leaseOwner, p)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func await[T any](t *testing.T, c <-chan T) T {
	t.Helper()
	select {
	case value := <-c:
		return value
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for token test")
	}
	var zero T
	return zero
}

func TestTokenLeaseRejectsAnObsoleteExchangeWithoutReplacingNewestCache(t *testing.T) {
	l := testLease(t)
	a, err := l.Begin(leaseOwner, modernTarget)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	exited := make(chan error, 1)
	go func() {
		_, err := l.fetch(context.Background(), a, false, func(_ context.Context, _ Owner, _ Target) (SFUToken, error) {
			close(entered)
			<-release
			return SFUToken{URL: sfuURL, JWT: "obsolete"}, nil
		})
		exited <- err
	}()
	await(t, entered)
	if _, err := l.fetch(context.Background(), a, true, func(context.Context, Owner, Target) (SFUToken, error) {
		t.Fatal("second in-flight fetch")
		return SFUToken{}, nil
	}); !errors.Is(err, ErrTokenBusy) {
		t.Fatalf("concurrent fetch: %v", err)
	}
	var applied bool
	if err := l.Commit(a, func() { applied = true }); err == nil || applied {
		t.Fatal("installation used pending token")
	}
	b, err := l.Begin(leaseOwner, modernTarget)
	if err != nil {
		t.Fatal(err)
	}
	fetchNew := func(_ context.Context, o Owner, target Target) (SFUToken, error) {
		if o != leaseOwner || target != modernTarget {
			t.Fatal("scope did not match new installation")
		}
		return SFUToken{URL: sfuURL, JWT: "newest"}, nil
	}
	if _, err := l.fetch(context.Background(), b, true, fetchNew); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := await(t, exited); !errors.Is(err, ErrAbandonedToken) {
		t.Fatalf("obsolete result escaped: %v", err)
	}
	got, err := l.fetch(context.Background(), b, false, func(context.Context, Owner, Target) (SFUToken, error) {
		t.Fatal("new token was not cached")
		return SFUToken{}, nil
	})
	if err != nil || got.JWT != "newest" {
		t.Fatalf("cache after displaced result: %v, %v", got, err)
	}
	if err := l.Commit(b, func() { applied = true }); err != nil || !applied {
		t.Fatalf("new token cannot be installed: %v", err)
	}
	l.Close()
	if err := l.Commit(b, func() { t.Fatal("closed generation committed") }); !errors.Is(err, ErrAbandonedToken) {
		t.Fatalf("closed commit: %v", err)
	}
}

func TestTokenLeaseDoesNotReuseAcrossChangedParticipationOrFlow(t *testing.T) {
	l := testLease(t)
	if _, err := l.Begin(leaseOwner, modernTarget); err != nil {
		t.Fatal(err)
	}
	other := leaseOwner
	other.Member = "different-join"
	if _, err := l.Begin(other, modernTarget); err == nil {
		t.Fatal("took over a different membership")
	}
	if _, err := l.Begin(leaseOwner, Target{Flow: LegacyOpenID, URL: tokenURL}); err == nil {
		t.Fatal("silently changed encrypted identity dialect")
	}
}

func TestTokenLeaseClosesWhileTokenExchangeIsInProgress(t *testing.T) {
	l := testLease(t)
	ticket, err := l.Begin(leaseOwner, modernTarget)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	exited := make(chan error, 1)
	go func() {
		_, err := l.fetch(context.Background(), ticket, false, func(context.Context, Owner, Target) (SFUToken, error) {
			close(entered)
			<-release
			return SFUToken{URL: sfuURL, JWT: "unused"}, nil
		})
		exited <- err
	}()
	await(t, entered)
	l.Close()
	close(release)
	if err := await(t, exited); !errors.Is(err, ErrAbandonedToken) {
		t.Fatalf("closed result escaped: %v", err)
	}
}

func TestFailedForcedRefreshInvalidatesPreviouslyRejectedToken(t *testing.T) {
	l := testLease(t)
	ticket, err := l.Begin(leaseOwner, modernTarget)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.fetch(context.Background(), ticket, false, func(context.Context, Owner, Target) (SFUToken, error) {
		return SFUToken{URL: sfuURL, JWT: "no-longer-usable"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.fetch(context.Background(), ticket, true, func(context.Context, Owner, Target) (SFUToken, error) {
		return SFUToken{}, errors.New("refresh refused")
	}); err == nil {
		t.Fatal("failed refresh was accepted")
	}
	if err := l.Commit(ticket, func() { t.Fatal("previously rejected token was installed") }); !errors.Is(err, ErrAbandonedToken) {
		t.Fatalf("commit after failed refresh: %v", err)
	}
}
