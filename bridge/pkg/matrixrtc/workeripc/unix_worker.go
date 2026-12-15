//go:build linux

package workeripc

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

var ErrLocalWorkerSocket = errors.New("RTC worker requires a fresh socket in an authenticated local runtime directory")

// LocalWorkerSocketPolicy is an explicit cross-container transport opt-in.
// GID grants filesystem traversal/connect permissions. Only the designated
// Unix UID and the worker owner pass the kernel peer-identity check.
type LocalWorkerSocketPolicy struct {
	GroupID   uint32 `json:"group_id"`
	BridgeUID uint32 `json:"bridge_uid"`
}

func (p LocalWorkerSocketPolicy) Valid() bool {
	return p.GroupID > 0 && p.GroupID < ^uint32(0) && p.BridgeUID > 0 && p.BridgeUID < ^uint32(0)
}

func (p LocalWorkerSocketPolicy) acceptsPeer(owner, uid uint32) bool {
	return uid == owner || (p.Valid() && uid == p.BridgeUID)
}

func checkSocketPath(path string) error {
	return checkWorkerSocket(path, nil, true)
}

// CheckWorkerSocketDirectory is read-only and can be used before startup
// even if a socket already exists (the actual bind still requires absence).
func CheckWorkerSocketDirectory(path string, policy *LocalWorkerSocketPolicy) error {
	return checkWorkerSocket(path, policy, false)
}

func checkWorkerSocket(path string, policy *LocalWorkerSocketPolicy, fresh bool) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || len(path) >= 104 {
		return ErrLocalWorkerSocket
	}
	dir := filepath.Dir(path)
	exact, e := filepath.EvalSymlinks(dir)
	if e != nil || exact != dir {
		return ErrLocalWorkerSocket
	}
	var st unix.Stat_t
	if e = unix.Lstat(dir, &st); e != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Uid != uint32(os.Geteuid()) {
		return ErrLocalWorkerSocket
	}
	mode := st.Mode & 0777
	if policy == nil {
		if mode != 0700 {
			return ErrLocalWorkerSocket
		}
	} else {
		if !policy.Valid() || st.Gid != policy.GroupID || (mode != 0710 && mode != 0750) {
			return ErrLocalWorkerSocket
		}
		// A protected immediate parent is not sufficient if another
		// account can rename an intermediate directory. Accept normal
		// root-owned sticky temp roots but never an unowned writable path.
		for ancestor := filepath.Dir(dir); ; ancestor = filepath.Dir(ancestor) {
			var a unix.Stat_t
			if e := unix.Lstat(ancestor, &a); e != nil || a.Mode&unix.S_IFMT != unix.S_IFDIR ||
				(a.Uid != 0 && a.Uid != uint32(os.Geteuid())) ||
				(a.Mode&0022 != 0 && !(a.Uid == 0 && a.Mode&unix.S_ISVTX != 0)) {
				return ErrLocalWorkerSocket
			}
			if ancestor == "/" {
				break
			}
		}
	}
	if fresh {
		if _, e = os.Lstat(path); !errors.Is(e, os.ErrNotExist) {
			return ErrLocalWorkerSocket
		}
	}
	return nil
}

func ownedByWorker(path string) bool {
	var st unix.Stat_t
	return unix.Lstat(path, &st) == nil && st.Uid == uint32(os.Geteuid())
}

func exactUnixWorkerPeer(stream *net.UnixConn, policy LocalWorkerSocketPolicy) bool {
	raw, e := stream.SyscallConn()
	if e != nil {
		return false
	}
	valid := false
	e = raw.Control(func(fd uintptr) {
		cred, e := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		valid = e == nil && cred != nil && policy.acceptsPeer(uint32(os.Geteuid()), cred.Uid)
	})
	return e == nil && valid
}

// ServeLocalWorker retains the private same-owner transport.
func ServeLocalWorker(ctx context.Context, path string, frontend Frontend, maxConnections int) error {
	return ServeWorkerSocket(ctx, path, nil, frontend, maxConnections)
}

// ServeWorkerSocket permits one separately configured local bridge identity
// without making the crypto state or secret files group-accessible. It never
// removes a pre-existing socket, symlink, or regular file.
func ServeWorkerSocket(ctx context.Context, path string, policy *LocalWorkerSocketPolicy, frontend Frontend, maxConnections int) error {
	var access LocalWorkerSocketPolicy
	if policy != nil {
		access = *policy
		policy = &access
	}
	if ctx == nil || ctx.Err() != nil || maxConnections < 1 || maxConnections > 256 || checkWorkerSocket(path, policy, true) != nil {
		return ErrLocalWorkerSocket
	}
	l, e := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if e != nil {
		return errors.Join(ErrLocalWorkerSocket, e)
	}
	l.SetUnlinkOnClose(false)
	observed, e := os.Lstat(path)
	if e != nil || observed.Mode()&os.ModeSocket == 0 || !ownedByWorker(path) {
		l.Close()
		return ErrLocalWorkerSocket
	}
	defer func() {
		actual, e := os.Lstat(path)
		if e == nil && actual.Mode()&os.ModeSocket != 0 && os.SameFile(actual, observed) {
			_ = os.Remove(path)
		}
	}()
	mode := os.FileMode(0600)
	if policy != nil {
		mode = 0660
		if e = os.Lchown(path, -1, int(access.GroupID)); e != nil {
			l.Close()
			return errors.Join(ErrLocalWorkerSocket, e)
		}
	}
	if e = os.Chmod(path, mode); e != nil {
		l.Close()
		return errors.Join(ErrLocalWorkerSocket, e)
	}
	actual, e := os.Lstat(path)
	verified := e == nil && os.SameFile(actual, observed) && actual.Mode()&os.ModeSocket != 0 && actual.Mode().Perm() == mode
	if verified && policy != nil {
		var st unix.Stat_t
		verified = unix.Lstat(path, &st) == nil && st.Uid == uint32(os.Geteuid()) && st.Gid == access.GroupID
	}
	if !verified || checkWorkerSocket(path, policy, false) != nil {
		l.Close()
		return ErrLocalWorkerSocket
	}
	return serveWorkerListener(ctx, l, frontend, maxConnections, func(conn net.Conn) bool {
		stream, ok := conn.(*net.UnixConn)
		return ok && exactUnixWorkerPeer(stream, access)
	})
}

func serveWorkerListener(parent context.Context, l net.Listener, f Frontend, limit int, allow func(net.Conn) bool) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = l.Close() })
	defer stop()
	defer l.Close()
	slots := make(chan struct{}, limit)
	var active sync.WaitGroup
	defer func() { cancel(); active.Wait() }()
	for ctx.Err() == nil {
		conn, e := l.Accept()
		if e != nil {
			if ctx.Err() != nil {
				return nil
			}
			return e
		}
		if !allow(conn) || ctx.Err() != nil {
			_ = conn.Close()
			continue
		}
		select {
		case slots <- struct{}{}:
			active.Go(func() {
				defer func() { <-slots }()
				_ = f.Serve(ctx, conn)
			})
		default:
			_ = conn.Close()
		}
	}
	return nil
}
