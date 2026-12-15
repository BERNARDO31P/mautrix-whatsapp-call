//go:build linux

// Package identity isolates the Linux device ownership handoff. It does not
// open, replace, or interpret the old Rust SDK's cryptographic database.
package identity

import (
	"errors"
	"os"
	"sync"

	"golang.org/x/sys/unix"
)

const provisionLock = ".provision.lock"
const cryptoLock = ".crypto-owner.lock"

var ErrBusy = errors.New("MatrixRTC device is owned by another worker or provisioner")
var ErrInvalidIdentity = errors.New("invalid MatrixRTC device ownership directory or lock")

type Lease struct {
	mu                sync.Mutex
	dir               *os.Root
	provision, crypto *os.File
}

// Acquire uses exactly the Rust worker/provisioner's lock filenames and
// acquisition order. Retain the lease for the entire identity lifetime.
func Acquire(deviceDir string) (*Lease, error) {
	before, err := os.Lstat(deviceDir)
	if err != nil || !privateDir(before) {
		return nil, ErrInvalidIdentity
	}
	root, err := os.OpenRoot(deviceDir)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			_ = root.Close()
		}
	}()
	now, err := root.Stat(".")
	if err != nil || !os.SameFile(before, now) {
		return nil, ErrInvalidIdentity
	}
	p, err := lock(root, provisionLock)
	if err != nil {
		return nil, err
	}
	c, err := lock(root, cryptoLock)
	if err != nil {
		_ = p.Close()
		return nil, err
	}
	success = true
	return &Lease{dir: root, provision: p, crypto: c}, nil
}

func privateDir(info os.FileInfo) bool {
	return info != nil && info.IsDir() && info.Mode().Perm()&0077 == 0
}

func lock(root *os.Root, name string) (*os.File, error) {
	f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			_ = f.Close()
		}
	}()
	if !samePrivateRegular(root, name, f) {
		return nil, ErrInvalidIdentity
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, ErrBusy
		}
		return nil, err
	}
	if !samePrivateRegular(root, name, f) {
		return nil, ErrInvalidIdentity
	}
	success = true
	return f, nil
}

func samePrivateRegular(root *os.Root, name string, f *os.File) bool {
	file, err := f.Stat()
	if err != nil || !file.Mode().IsRegular() || file.Mode().Perm()&0077 != 0 {
		return false
	}
	current, err := root.Lstat(name)
	return err == nil && current.Mode().IsRegular() && current.Mode().Perm()&0077 == 0 && os.SameFile(current, file)
}

// Live fails closed if someone replaces a lock path. Never unlink lockfiles;
// contenders must coordinate through the same, persistent inode.
func (l *Lease) Live() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dir != nil && samePrivateRegular(l.dir, provisionLock, l.provision) && samePrivateRegular(l.dir, cryptoLock, l.crypto)
}

func (l *Lease) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.dir == nil {
		return nil
	}
	err := errors.Join(l.crypto.Close(), l.provision.Close(), l.dir.Close())
	l.dir, l.provision, l.crypto = nil, nil, nil
	return err
}
