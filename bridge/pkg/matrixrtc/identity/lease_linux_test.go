//go:build linux

package identity

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func privateTestDir(t *testing.T) string {
	t.Helper()
	d := t.TempDir()
	if err := os.Chmod(d, 0700); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestAcquireHonorsBothPersistentWorkerLocks(t *testing.T) {
	dir := privateTestDir(t)
	holder, err := Acquire(dir)
	if err != nil || !holder.Live() {
		t.Fatalf("could not acquire identity: %v", err)
	}
	defer holder.Close()
	if other, err := Acquire(dir); other != nil || !errors.Is(err, ErrBusy) {
		t.Fatalf("second owner acquired identity: %v", err)
	}
	if flock, err := exec.LookPath("flock"); err == nil {
		for _, filename := range []string{provisionLock, cryptoLock} {
			err := exec.Command(flock, "-n", filepath.Join(dir, filename), "true").Run()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 {
				t.Fatalf("separate process lock exclusion: %v", err)
			}
		}
	}
	if err := holder.Close(); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{provisionLock, cryptoLock} {
		if _, err := os.Stat(filepath.Join(dir, file)); err != nil {
			t.Fatal("lockfile was unlinked")
		}
	}
	next, err := Acquire(dir)
	if err != nil || !next.Live() {
		t.Fatalf("released lease was not reusable: %v", err)
	}
	next.Close()
}

func TestReplacedOrSymlinkedLockFailsClosed(t *testing.T) {
	dir := privateTestDir(t)
	l, err := Acquire(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	lockPath := filepath.Join(dir, cryptoLock)
	if err := os.Rename(lockPath, lockPath+".previous"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(lockPath+".previous", lockPath); err != nil {
		t.Fatal(err)
	}
	if l.Live() {
		t.Fatal("lease accepted replaced lock path")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if other, err := Acquire(dir); other != nil || err == nil {
		t.Fatal("followed a substituted symlink")
	}
}
