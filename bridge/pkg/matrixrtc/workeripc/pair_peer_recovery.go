//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type peerReappearance struct {
	observe func() (sfuroom.PeerManifest, error)
	current func() bool
}

func (p peerReappearance) wait(task context.Context) (sfuroom.PeerManifest, error) {
	for task.Err() == nil && p.current() {
		manifest, err := p.observe()
		if err == nil && manifest.ParticipantSID != "" && p.current() && task.Err() == nil {
			return manifest, nil
		}
		if !errors.Is(err, sfuroom.ErrPeerAbsent) {
			return sfuroom.PeerManifest{}, errors.Join(ErrUnverifiedPickup, err)
		}
		if !waitHumanAudio(task, 40*time.Millisecond) {
			break
		}
	}
	return sfuroom.PeerManifest{}, errors.Join(ErrUnverifiedPickup, task.Err())
}

// recoverPeerSenderEpoch does not request a focus lease, replace the local
// transport or signal a new answer. The connected actor must have already
// stopped all previous lanes and independently retained Matrix admission.
func (r *JoinedGoRoom) recoverPeerSenderEpoch(task context.Context, room *sfuroom.Room, c GoConnectedRoomConfig,
	owner *pairRecoveryOwner, approved func() bool) (AdmittedGoMedia, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.outbound
	if task.Err() != nil || !r.Live() || !room.Usable() || r.keyWatching.Load() ||
		m.Scope == nil || m.Scope != c.Media.Scope || m.Generation != c.Media.Generation ||
		len(m.Peers) != 1 || m.Peers[0] != c.Human || m.Current == nil || !m.Current() || !approved() {
		return AdmittedGoMedia{}, ErrUnverifiedPickup
	}
	// Confirm the *same* physical receive route under the lock; the approval
	// callback inspects it directly and must not acquire r.mu recursively.
	if c.HumanFlow == r.plan.Membership.Target.Flow {
		if r.primarySFU() != room {
			return AdmittedGoMedia{}, ErrUnverifiedPickup
		}
	} else if r.receiveLinks[c.HumanFlow].room != room {
		return AdmittedGoMedia{}, ErrUnverifiedPickup
	}
	m.Scope.SuspendLocal()
	success := false
	defer func() {
		if !success {
			r.cancel()
		}
	}()
	tmp := m
	tmp.Current = func() bool { return owner.authority.current() && m.Current() && approved() && room.Usable() }
	if c.recoveryAudience != nil {
		if err := c.recoveryAudience(task, tmp.Current); err != nil {
			return AdmittedGoMedia{}, err
		}
	}
	index, expiry := r.keyIndex+1, time.Now().Add(mediaKeyMaxAge)
	if err := r.distributeSenderKey(task, tmp, index, nil); err != nil || task.Err() != nil || !tmp.Current() {
		return AdmittedGoMedia{}, errors.Join(ErrUnverifiedPickup, err, task.Err())
	}
	r.keyIndex = index
	r.keyExpiry.Store(&expiry)
	success = true
	return m, nil
}

func (s *GoConnectedRoomCall) peerReappearance(owner *pairRecoveryOwner) (*sfuroom.Room, peerReappearance) {
	c := s.config
	room := s.room.receiveRoom(c.HumanFlow)
	if room == nil || !room.Usable() {
		return nil, peerReappearance{}
	}
	current := func() bool {
		return owner.authority.current() && s.room.Live() && room.Usable() && c.Media.Scope.PeerCurrent(c.Human)
	}
	return room, peerReappearance{current: current, observe: func() (sfuroom.PeerManifest, error) {
		return room.ObservePeerManifest(c.Media.Scope, sfuroom.ManifestRequest{Peer: c.Human, Flow: c.HumanFlow, Current: current})
	}}
}
