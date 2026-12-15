//go:build linux

package workeripc

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

type fixtureListener struct {
	available chan net.Conn
	shut      chan struct{}
	didAccept chan struct{}
	once      sync.Once
}

func (l *fixtureListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.available:
		l.didAccept <- struct{}{}
		return c, nil
	case <-l.shut:
		return nil, net.ErrClosed
	}
}
func (l *fixtureListener) Addr() net.Addr { return &net.UnixAddr{Name: "fixture", Net: "unix"} }
func (l *fixtureListener) Close() error   { l.once.Do(func() { close(l.shut) }); return nil }

func TestLocalWorkerListenerRunsActualWireHealthAndStopsAcceptedPeers(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	listener := &fixtureListener{available: make(chan net.Conn, 2), shut: make(chan struct{}), didAccept: make(chan struct{}, 2)}
	done := make(chan error, 1)
	go func() { done <- serveWorkerListener(ctx, listener, Frontend{}, 2, func(net.Conn) bool { return true }) }()
	local, remote := net.Pipe()
	defer remote.Close()
	listener.available <- local
	_ = remote.SetDeadline(time.Now().Add(time.Second))
	if e := rtcwire.Write(remote, rtcwire.Message{Type: "ping", CallID: "health"}); e != nil {
		t.Fatal(e)
	}
	reply, e := rtcwire.Read(remote)
	if e != nil || reply.Type != "pong" || reply.CallID != "health" {
		t.Fatal(reply.Type, e)
	}
	stalled, writer := net.Pipe()
	defer writer.Close()
	listener.available <- stalled
	for range 2 {
		select {
		case <-listener.didAccept:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	stop()
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("listener outlived canceled worker")
	}
}

func TestSocketSelectionDoesNotRemoveExistingFileOrUseUnsafeDirectory(t *testing.T) {
	base, e := os.MkdirTemp("", "rtc-socket.")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(base)
	p := filepath.Join(base, "worker.sock")
	if e := checkSocketPath(p); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(p, []byte("existing"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := checkSocketPath(p); e == nil {
		t.Fatal("selected an existing non-socket")
	}
	b, e := os.ReadFile(p)
	if e != nil || string(b) != "existing" {
		t.Fatal("modified existing path", e)
	}
	if e = os.Chmod(base, 0755); e != nil {
		t.Fatal(e)
	}
	if e = checkSocketPath(filepath.Join(base, "new.sock")); e == nil {
		t.Fatal("public runtime directory accepted")
	}
}

func TestSharedWorkerSocketRequiresPinnedGroupAndNonWritableDirectoryChain(t *testing.T) {
	base, e := os.MkdirTemp("", "rtc-group-socket.")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(base)
	parent := filepath.Join(base, "guarded")
	if e := os.Mkdir(parent, 0700); e != nil {
		t.Fatal(e)
	}
	runtime := filepath.Join(parent, "runtime")
	if e := os.Mkdir(runtime, 0750); e != nil {
		t.Fatal(e)
	}
	policy := LocalWorkerSocketPolicy{GroupID: uint32(os.Getegid()), BridgeUID: uint32(os.Geteuid()) + 1}
	if policy.GroupID == 0 {
		policy.GroupID = 29319
		if e := os.Chown(runtime, -1, int(policy.GroupID)); e != nil {
			t.Fatal(e)
		}
	}
	path := filepath.Join(runtime, "worker.sock")
	if e := checkWorkerSocket(path, &policy, true); e != nil {
		t.Fatal("the distinct guarded connector volume was refused:", e)
	}
	wrong := policy
	wrong.GroupID++
	if e := CheckWorkerSocketDirectory(path, &wrong); e == nil {
		t.Fatal("allowed an unrelated filesystem group")
	}
	for _, unsafe := range []os.FileMode{0770, 0755, 0730} {
		if e := os.Chmod(runtime, unsafe); e != nil {
			t.Fatal(e)
		}
		if e := checkWorkerSocket(path, &policy, true); e == nil {
			t.Fatal("accepted unsafe socket directory mode", unsafe)
		}
	}
	if e := os.Chmod(runtime, 0710); e != nil {
		t.Fatal(e)
	}
	if e := os.Chmod(parent, 0770); e != nil {
		t.Fatal(e)
	}
	if e := checkWorkerSocket(path, &policy, true); e == nil {
		t.Fatal("allowed a connector to replace an ancestor of the socket")
	}
	if e := os.Chmod(parent, 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(path, []byte("do not remove"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := CheckWorkerSocketDirectory(path, &policy); e != nil {
		t.Fatal(e)
	}
	if e := checkWorkerSocket(path, &policy, true); e == nil {
		t.Fatal("accepted an already occupied socket filename")
	}
	if b, e := os.ReadFile(path); e != nil || string(b) != "do not remove" {
		t.Fatal("socket validation modified another file:", e)
	}
}

func TestConnectorPeerAuthorizationDoesNotGrantOtherGroupMembersAccess(t *testing.T) {
	const own = 42
	p := LocalWorkerSocketPolicy{GroupID: 29319, BridgeUID: 1001}
	for _, peer := range []uint32{0, own, p.BridgeUID, p.GroupID, 1002} {
		if p.acceptsPeer(own, peer) != (peer == own || peer == p.BridgeUID) {
			t.Fatalf("inconsistent local peer credential rule for uid=%d", peer)
		}
	}
	if (LocalWorkerSocketPolicy{}).acceptsPeer(own, p.BridgeUID) {
		t.Fatal("same-owner default was widened")
	}
}
