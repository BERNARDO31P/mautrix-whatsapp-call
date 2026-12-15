//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"sync"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

type runtimeOwnerKey struct{ login, ghost string }
type profileEntry struct {
	runtime *GoProfileRuntime
	backend CallLoop
}

// GoProfileRegistry dispatches by both existing gateway ownership IDs.
// Readiness neither provisions a ghost nor discovers a foreign portal.
type GoProfileRegistry struct {
	mu      sync.RWMutex
	closed  bool
	entries map[runtimeOwnerKey]*profileEntry
}

func NewGoProfileRegistry() *GoProfileRegistry {
	return &GoProfileRegistry{entries: make(map[runtimeOwnerKey]*profileEntry)}
}

var _ streamBackend = (*GoProfileRegistry)(nil)

func (r *GoProfileRegistry) Add(login string, runtime *GoProfileRuntime) error {
	if r == nil || login == "" || len(login) > 256 || runtime == nil || !runtime.Live() {
		return ErrGoProfileRuntime
	}
	ghost := runtime.config.Profile.Pin().User
	key := runtimeOwnerKey{login, ghost}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || len(r.entries) >= 4096 || r.entries[key] != nil {
		return ErrGoProfileRuntime
	}
	r.entries[key] = &profileEntry{runtime: runtime, backend: runtime.Backend()}
	return nil
}

func (r *GoProfileRegistry) IncomingReady() bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return false
	}
	for _, entry := range r.entries {
		if entry.runtime.Live() && entry.backend.IncomingReady() {
			return true
		}
	}
	return false
}

// AllProfilesReady applies only to cutover. The existing connector readiness
// check intentionally remains available when any eligible profile can serve.
func (r *GoProfileRegistry) AllProfilesReady(expected int) bool {
	if r == nil || expected < 1 {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || len(r.entries) != expected {
		return false
	}
	for _, entry := range r.entries {
		if entry == nil || !entry.runtime.Live() || !entry.backend.IncomingReady() {
			return false
		}
	}
	return true
}

func (r *GoProfileRegistry) Handle(context.Context, rtcwire.Message, *rtcwire.Peer) error {
	return ErrGoProfileRuntime
}

func (r *GoProfileRegistry) HandleStream(ctx context.Context, req rtcwire.Message, peer *rtcwire.Peer, interrupt func()) error {
	if r == nil || ctx == nil || ctx.Err() != nil || !validCall(req) {
		return ErrGoProfileRuntime
	}
	r.mu.RLock()
	entry := r.entries[runtimeOwnerKey{req.LoginID, req.GhostMXID}]
	closed := r.closed
	r.mu.RUnlock()
	if closed || entry == nil || !entry.runtime.Live() {
		return ErrGoProfileRuntime
	}
	return entry.backend.HandleStream(ctx, req, peer, interrupt)
}

func (r *GoProfileRegistry) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	r.closed = true
	unique := make(map[*GoProfileRuntime]bool, len(r.entries))
	for _, entry := range r.entries {
		unique[entry.runtime] = true
	}
	clear(r.entries)
	r.mu.Unlock()
	var e error
	for runtime := range unique {
		e = errors.Join(e, runtime.Close())
	}
	return e
}
