// Package replay persists the bridge worker's call-ID barriers. A successful
// result is only one input to call admission, never an authorization itself.
package replay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultRetention = 90 * 24 * time.Hour
	MaxRetention     = 3650 * 24 * time.Hour
	pendingLimit     = 32
	writerLimit      = 2
	pruneEvery       = 128
)

var (
	ErrQueueFull = errors.New("worker replay persistence queue full")
	ErrClosed    = errors.New("worker replay persistence stopped")
)

type Store struct {
	mu            sync.Mutex
	files         sync.RWMutex
	root          *os.Root
	closed        bool
	jobs          sync.WaitGroup
	pending       chan struct{}
	writers       chan struct{}
	registrations atomic.Uint64
	retention     time.Duration
	now           func() time.Time
}

// OpenExisting uses the worker's existing seen-calls layout. The caller
// creates/anchors the private directory under the worker owner lock.
func OpenExisting(dir string, retention time.Duration) (*Store, error) {
	return open(dir, retention, time.Now)
}

func open(dir string, retention time.Duration, now func() time.Time) (*Store, error) {
	if retention < 24*time.Hour || retention > MaxRetention || now == nil {
		return nil, errors.New("invalid worker replay retention")
	}
	before, err := os.Lstat(dir)
	if err != nil || !before.IsDir() || before.Mode().Perm()&0077 != 0 {
		return nil, errors.New("replay directory must be private")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	after, err := root.Stat(".")
	if err != nil || !os.SameFile(before, after) {
		_ = root.Close()
		return nil, errors.New("replay directory changed")
	}
	s := &Store{root: root, pending: make(chan struct{}, pendingLimit), writers: make(chan struct{}, writerLimit), retention: retention, now: now}
	if err := s.prune(); err != nil {
		_ = root.Close()
		return nil, err
	}
	return s, nil
}

func fileName(login, call string) (string, error) {
	if login == "" || call == "" || len(login) > 256 || len(call) > 256 ||
		strings.ContainsAny(login+call, "\x00\n\r") {
		return "", errors.New("invalid worker call identity")
	}
	sum := sha256.Sum256([]byte(login + "\x00" + call))
	return hex.EncodeToString(sum[:]) + ".seen", nil
}

func validReplayName(name string) bool {
	stem, ok := strings.CutSuffix(name, ".seen")
	return ok && len(stem) == 64 && strings.IndexFunc(stem, func(r rune) bool { return !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f' || r >= 'A' && r <= 'F') }) == -1
}

func (s *Store) Contains(login, call string) (bool, error) {
	name, err := fileName(login, call)
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, ErrClosed
	}
	_, err = s.root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

type outcome struct {
	fresh bool
	err   error
}

// Register returns true only after an exclusive marker and its directory
// entry are durable. Canceling the waiter cannot free writer capacity or
// erase a marker that survives the canceled operation.
func (s *Store) Register(ctx context.Context, login, call string) (bool, error) {
	name, err := fileName(login, call)
	if err != nil {
		return false, err
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false, ErrClosed
	}
	select {
	case s.pending <- struct{}{}:
		s.jobs.Add(1)
	default:
		s.mu.Unlock()
		return false, ErrQueueFull
	}
	s.mu.Unlock()
	release := func() { <-s.pending; s.jobs.Done() }
	select {
	case <-ctx.Done():
		release()
		return false, ctx.Err()
	case s.writers <- struct{}{}:
	}
	if ctx.Err() != nil {
		<-s.writers
		release()
		return false, ctx.Err()
	}
	done := make(chan outcome, 1)
	go func() {
		defer release()
		defer func() { <-s.writers }()
		fresh, err := s.register(name, login, call)
		done <- outcome{fresh, err}
	}()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case result := <-done:
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return result.fresh, result.err
	}
}

func (s *Store) register(name, login, call string) (bool, error) {
	if s.registrations.Add(1)%pruneEvery == 0 {
		if err := s.prune(); err != nil {
			return false, err
		}
	}
	s.files.RLock()
	defer s.files.RUnlock()
	f, err := s.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := io.WriteString(f, login+"\n"+call+"\n"); err != nil {
		_ = f.Close()
		return false, err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return false, err
	}
	dir, err := s.root.Open(".")
	if err != nil {
		return false, err
	}
	if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) prune() error {
	s.files.Lock()
	defer s.files.Unlock()
	cutoff := s.now().Add(-s.retention)
	dir, err := s.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	for {
		entries, err := dir.ReadDir(128)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		for _, entry := range entries {
			name := entry.Name()
			if !validReplayName(name) || !entry.Type().IsRegular() {
				continue
			}
			info, err := s.root.Lstat(name)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() || !info.ModTime().Before(cutoff) {
				continue
			}
			if err := s.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	return dir.Sync()
}

func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	s.jobs.Wait()
	return s.root.Close()
}
