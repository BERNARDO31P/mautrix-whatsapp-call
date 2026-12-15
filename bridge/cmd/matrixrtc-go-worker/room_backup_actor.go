//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"maunium.net/go/mautrix/crypto"
)

type signallingBackupJob struct {
	grant   prepared.RoomBackupGrant
	session *crypto.InboundGroupSession
}

type signallingBackupActor struct {
	stop context.CancelFunc
	done chan struct{}
}

func (a *signallingBackupActor) Close() {
	if a != nil {
		a.stop()
		<-a.done
	}
}

// The queue is bounded; a slow or unavailable backup never blocks a
// call in real time. Receipts likewise have a fixed per-profile ceiling;
// an exhausted receipt store refuses new writes rather than risking a
// retry of a previously ambiguous encryption upload.
func startSignallingBackup(task, life context.Context, state, dir string, p *prepared.GoDeviceProfile, auth *focus.Authorization, lease *stateLease) (*signallingBackupActor, error) {
	if task == nil || task.Err() != nil || life == nil || life.Err() != nil || p == nil || !p.Live() || auth == nil || !lease.Live() {
		return nil, prepared.ErrRoomBackupScope
	}
	pin := p.Pin()
	lane, e := auth.OpenDeviceProvisioning(task, pin.User, pin.Device, p.Live)
	if e != nil {
		return nil, e
	}
	draft, e := initialDraftWithLease(task, state, lane.Identity(), lease, nil)
	if e != nil {
		return nil, e
	}
	authority, e := draft.AuthorizeRoomBackup(lane.Identity(), pin)
	if e != nil {
		return nil, e
	}
	backupVersion, e := initialBackupVersionPin(state, pin.User)
	if e != nil {
		return nil, e
	}
	authority, e = authority.WithPinnedVersion(backupVersion)
	if e != nil {
		return nil, e
	}
	return startSignallingBackupQueue(life, dir, p, auth, lease, authority)
}

func startMigratedSignallingBackup(task, life context.Context, dir string, p *prepared.GoDeviceProfile, auth *focus.Authorization, lease *stateLease) (*signallingBackupActor, error) {
	if task == nil || task.Err() != nil || life == nil || life.Err() != nil || p == nil || !p.Live() || auth == nil || !lease.Live() {
		return nil, errConfig
	}
	pin := p.Pin()
	lane, e := auth.OpenDeviceProvisioning(task, pin.User, pin.Device, p.Live)
	if e != nil {
		return nil, e
	}
	authority, has, e := migratedBackupBinding(task, dir, lane, pin)
	if e != nil || !has {
		return nil, e
	}
	return startSignallingBackupQueue(life, dir, p, auth, lease, authority)
}

func startSignallingBackupQueue(life context.Context, dir string, p *prepared.GoDeviceProfile, auth *focus.Authorization, lease *stateLease, authority prepared.RoomBackupAuthority) (*signallingBackupActor, error) {
	pin := p.Pin()
	folder := filepath.Join(dir, "signalling-backups")
	if e := privateDir(folder, true); e != nil {
		return nil, e
	}
	ctx, stop := context.WithCancel(life)
	queue := make(chan signallingBackupJob, 8)
	actor := &signallingBackupActor{stop: stop, done: make(chan struct{})}
	if e := p.ConfigureOwnRoomBackup(func(grant prepared.RoomBackupGrant, session *crypto.InboundGroupSession) {
		if ctx.Err() != nil || grant.Current == nil || !grant.Current() || !p.Live() {
			return
		}
		select {
		case queue <- signallingBackupJob{grant, session}:
		default:
		}
	}); e != nil {
		stop()
		return nil, e
	}
	go func() {
		defer close(actor.done)
		defer func() {
			for {
				select {
				case <-queue:
				default:
					return
				}
			}
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case job := <-queue:
				if ctx.Err() != nil {
					return
				}
				if !job.grant.Current() || !p.Live() {
					continue
				}
				entries, e := os.ReadDir(folder)
				if e != nil || len(entries) >= 512 {
					continue
				}
				req, stop := context.WithTimeout(ctx, 15*time.Second)
				live := func() bool { return req.Err() == nil && p.Live() && lease.Live() && job.grant.Current() }
				activeLane, e := auth.OpenDeviceProvisioning(req, pin.User, pin.Device, live)
				if e == nil {
					_ = deliverScopedRoomBackup(req, folder, activeLane, authority, job.grant, job.session, live)
				}
				stop()
			}
		}
	}()
	return actor, nil
}
