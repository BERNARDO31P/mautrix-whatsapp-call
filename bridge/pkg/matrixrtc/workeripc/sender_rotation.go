//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
)

const senderRenewalMargin = 45 * time.Second
const senderRenewalBudget = 35 * time.Second

type senderKeyDelivery func(context.Context, prepared.MediaKeyDelivery) error

func (r *JoinedGoRoom) distributeSenderKey(ctx context.Context, media AdmittedGoMedia, index uint8, switchMedia mediaCutover) error {
	return distributeSenderEpoch(ctx, media, index, mediaKeyDelay, r.plan.Membership.StableMemberType,
		func(ctx context.Context, request prepared.MediaKeyDelivery) error {
			return r.profile.SendMediaKey(ctx, r.plan.Membership.State, media.Scope, request)
		}, switchMedia)
}

// distributeSenderEpoch never selects a new epoch while the last approved
// recipient has not been sent the key. The previous epoch remains usable
// until the physical lane owner freezes its queue and commits the switch.
func distributeSenderEpoch(ctx context.Context, media AdmittedGoMedia, index uint8, delay time.Duration, stable bool,
	deliver senderKeyDelivery, switchMedia mediaCutover) error {
	if ctx == nil || ctx.Err() != nil || media.Current == nil || !media.Current() || media.Scope == nil || !media.Scope.IsLocal(media.Local) ||
		len(media.Peers) == 0 || len(media.Peers) != len(media.devices) || len(media.Peers) > 33 || delay < 0 || deliver == nil {
		return ErrJoinedGoRoom
	}
	live := func() bool { return ctx.Err() == nil && media.Current() }
	var key [32]byte
	if _, e := rand.Read(key[:]); e != nil {
		return e
	}
	defer clear(key[:])
	change, e := media.Scope.PrepareLocal(int(index), key[:])
	if e != nil {
		return e
	}
	for i, peer := range media.Peers {
		if !live() {
			return ErrJoinedGoRoom
		}
		if e = deliver(ctx, prepared.MediaKeyDelivery{
			Local: media.Local, Remote: peer, Index: int(index), Material: key[:], Change: change, Device: media.devices[i],
			StableKeyType: stable, Current: live,
		}); e != nil {
			return e
		}
	}
	if !live() {
		return ErrJoinedGoRoom
	}
	if e = media.Scope.MarkDistributed(change); e != nil {
		return e
	}
	window := time.NewTimer(delay)
	defer window.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-window.C:
	}
	if !live() {
		return ErrJoinedGoRoom
	}
	committed := false
	commit := func() error {
		if committed || !live() {
			return ErrJoinedGoRoom
		}
		if e := media.Scope.Activate(change); e != nil {
			return e
		}
		committed = true
		return nil
	}
	if switchMedia == nil {
		return commit()
	}
	e = switchMedia(commit)
	if e != nil || !committed {
		return errors.Join(ErrJoinedGoRoom, e)
	}
	return nil
}

// RunSenderRotation owns periodic renewal while this exact admitted
// membership is live. A replaced participation needs a separate new call
// authorization, not a new key issued to the old recipient list.
func (r *JoinedGoRoom) RunSenderRotation(ctx context.Context, switchMedia mediaCutover) error {
	if !r.Live() || ctx == nil || ctx.Err() != nil || switchMedia == nil || !r.keyWatching.CompareAndSwap(false, true) {
		return ErrJoinedGoRoom
	}
	defer r.keyWatching.Store(false)
	owner, stopOwner := context.WithCancel(ctx)
	fromRoom := context.AfterFunc(r.ctx, stopOwner)
	defer func() { fromRoom(); stopOwner() }()
	for owner.Err() == nil && r.Live() {
		expires := r.keyExpiry.Load()
		if expires == nil || !time.Now().Before(*expires) {
			return ErrJoinedGoRoom
		}
		delay := time.Until(expires.Add(-senderRenewalMargin))
		if delay > 0 {
			t := time.NewTimer(delay)
			select {
			case <-owner.Done():
				t.Stop()
				return owner.Err()
			case <-t.C:
			}
		}
		if e := r.rotateSenderOnce(owner, switchMedia); e != nil {
			return e
		}
	}
	return errors.Join(ErrJoinedGoRoom, owner.Err())
}

func (r *JoinedGoRoom) rotateSenderOnce(ctx context.Context, switchMedia mediaCutover) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	old := r.keyExpiry.Load()
	if !r.Live() || old == nil || !time.Now().Before(*old) || r.outbound.Scope == nil || r.outbound.Current == nil || !r.outbound.Current() {
		return ErrJoinedGoRoom
	}
	started := time.Now()
	if started.Before(old.Add(-senderRenewalMargin)) {
		// A controlled group handover replaced the epoch while this
		// scheduler was waiting on the previous deadline.
		return nil
	}
	nextExpiry := started.Add(mediaKeyMaxAge)
	deadline := started.Add(senderRenewalBudget)
	if old.Before(deadline) {
		deadline = *old
	}
	task, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	next := r.keyIndex + 1 // MatrixRTC has all 256 rolling-byte indices.
	e := r.distributeSenderKey(task, r.outbound, next, func(commit func() error) error {
		return switchMedia(func() error {
			if e := commit(); e != nil {
				return e
			}
			r.keyIndex = next
			r.keyExpiry.Store(&nextExpiry)
			return nil
		})
	})
	if e != nil {
		// An uncertain, partly sent epoch must never become a usable
		// outgoing key for any recipient. Stop local media and clean up.
		r.outbound.Scope.SuspendLocal()
		r.cancel()
	}
	return e
}
