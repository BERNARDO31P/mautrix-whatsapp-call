package replay

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReplayHasOneWinnerAcrossConcurrentAcceptsAndRestarts(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	s, err := OpenExisting(dir, DefaultRetention)
	if err != nil {
		t.Fatal(err)
	}
	var winners atomic.Int64
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			fresh, err := s.Register(context.Background(), "login", "call")
			if err != nil {
				t.Error(err)
				return
			}
			if fresh {
				winners.Add(1)
			}
		})
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatal("replay marker had more than one winner")
	}
	name, _ := fileName("login", "call")
	if record, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(record) != "login\ncall\n" {
		t.Fatalf("marker format changed: %v", err)
	}
	s.Close()
	next, err := OpenExisting(dir, DefaultRetention)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if fresh, err := next.Register(context.Background(), "login", "call"); fresh || err != nil {
		t.Fatal("replayed call survived restart")
	}
	if fresh, err := next.Register(context.Background(), "other", "call"); !fresh || err != nil {
		t.Fatal("call scopes collided across logins")
	}
}

func TestCanceledPersistenceDoesNotAuthorizeAndQueueIsBounded(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	s, err := OpenExisting(dir, DefaultRetention)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for range pendingLimit {
		s.pending <- struct{}{}
	}
	if fresh, err := s.Register(context.Background(), "login", "call"); fresh || !errors.Is(err, ErrQueueFull) {
		t.Fatal("queue overload authorized a call")
	}
	for range pendingLimit {
		<-s.pending
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if fresh, err := s.Register(ctx, "login", "call"); fresh || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled caller authorized")
	}
	if _, err := s.Register(context.Background(), "login\x00call", "x"); err == nil {
		t.Fatal("compound identity separator accepted in call part")
	}
}

func TestPruneRetiresOnlyExpiredReplayFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	stamp := time.Now()
	s, err := open(dir, 24*time.Hour, func() time.Time { return stamp })
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Register(context.Background(), "l", "c"); !ok || err != nil {
		t.Fatal(err)
	}
	s.Close()
	path := filepath.Join(dir, "unrelated")
	if err := os.WriteFile(path, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	next, err := open(dir, 24*time.Hour, func() time.Time { return stamp.Add(48 * time.Hour) })
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if present, err := next.Contains("l", "c"); present || err != nil {
		t.Fatal("expired replay marker retained")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("unrelated data was pruned")
	}
}
