package leave

import (
	"context"
	"encoding/json"
	"errors"
	"path"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

type publicationFence struct {
	Owner     Owner  `json:"owner"`
	CreatedMS uint64 `json:"created_ts"`
	ExpiresMS uint64 `json:"expires"`
}

func publicationPath(o Owner) (string, error) {
	owned, _, err := marker(o)
	if err != nil {
		return "", err
	}
	return publications + "/" + path.Base(owned), nil
}

func (j *Journal) readPublication(o Owner) (publicationFence, error) {
	name, err := publicationPath(o)
	if err != nil {
		return publicationFence{}, err
	}
	raw, err := j.read(name)
	if err != nil {
		return publicationFence{}, err
	}
	var p publicationFence
	if strictjson.Decode(raw, &p, true) != nil || p.Owner != o || p.CreatedMS == 0 || p.ExpiresMS == 0 {
		return publicationFence{}, ErrUnsettled
	}
	return p, nil
}

func (j *Journal) pendingPublication(o Owner) (publicationFence, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.check(); err != nil {
		return publicationFence{}, err
	}
	if err := j.owns(o); err != nil {
		return publicationFence{}, err
	}
	return j.readPublication(o)
}

func (j *Journal) fencePublication(p publicationFence) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.check(); err != nil {
		return err
	}
	if err := j.owns(p.Owner); err != nil {
		return err
	}
	if p.CreatedMS == 0 || p.ExpiresMS == 0 {
		return ErrUnsettled
	}
	name, err := publicationPath(p.Owner)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	if err = j.fresh(name, raw); err != nil {
		return err
	}
	return j.syncDir(publications)
}

func (j *Journal) settlePublication(p publicationFence) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.check(); err != nil {
		return err
	}
	got, err := j.readPublication(p.Owner)
	if err != nil || got != p {
		return ErrUnsettled
	}
	name, err := publicationPath(p.Owner)
	if err != nil {
		return err
	}
	if err = j.root.Remove(name); err != nil {
		return err
	}
	return j.syncDir(publications)
}

const legacyLifetime = 5 * time.Minute

// LegacyMembership implements a locally owned 3401 membership. It requires
// actual confirmed delayed-event support. A release can choose a separately
// reviewed short-expiry fallback if an upstream server cannot arm it.
type LegacyMembership struct {
	Journal        *Journal
	Backend        MatrixBackend
	Owner          Owner
	Target         focus.Target
	Video          bool
	DelayedTimeout time.Duration
	Current        func() bool

	mu                    sync.Mutex
	started               time.Time
	deadline, lastPublish time.Time
	delayID, memberEvent  string
	claimed, active       bool
}

func (l *LegacyMembership) Join(ctx context.Context) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Journal == nil || l.Backend.Authorization == nil || !l.Owner.valid() || l.Current == nil ||
		!l.Current() || l.claimed || ctx.Err() != nil || !l.Backend.AllowsTarget(l.Target) || l.Target.Flow != focus.LegacyOpenID ||
		l.DelayedTimeout < time.Second || l.DelayedTimeout > time.Minute {
		return "", ErrUnsettled
	}
	rows, err := l.Backend.ReadAuthoritative(ctx, l.Owner.Room)
	if err != nil {
		return "", err
	}
	s, err := readOwnedState(l.Owner, rows)
	if err != nil || s.active || !l.Current() {
		return "", ErrUnsettled
	}
	if err = l.Journal.Claim(l.Owner); err != nil {
		return "", err
	}
	l.claimed = true
	armStart := time.Now()
	l.delayID, err = ArmOnce(ctx, l.Journal, l.Backend, l.Owner, l.DelayedTimeout)
	if err != nil {
		return "", err
	}
	deadline := armStart.Add(l.DelayedTimeout * 3 / 4)
	l.deadline = deadline
	l.started = time.Now()
	active, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	return l.publish(active)
}

func (l *LegacyMembership) publish(ctx context.Context) (string, error) {
	if ctx.Err() != nil || !l.Current() || time.Now().After(l.deadline) {
		return "", ErrUnsettled
	}
	now := time.Now()
	elapsed := now.Sub(l.started)
	if elapsed < 0 || l.started.UnixMilli() <= 0 {
		return "", ErrUnsettled
	}
	state := publicationFence{Owner: l.Owner, CreatedMS: uint64(l.started.UnixMilli()), ExpiresMS: uint64((legacyLifetime + elapsed).Milliseconds())}
	if err := l.Journal.fencePublication(state); err != nil {
		return "", err
	}
	ack, err := l.Backend.PublishLegacyMembership(ctx, focus.LegacyJoin{Room: l.Owner.Room, Slot: l.Owner.Slot, User: l.Owner.User, Device: l.Owner.Device,
		Target: l.Target, Video: l.Video, CreatedMS: state.CreatedMS, ExpiresMS: state.ExpiresMS}, l.Current)
	if err != nil {
		l.active = false
		if errors.Is(err, focus.ErrStalePublication) {
			return "", errors.Join(err, l.Journal.settlePublication(state))
		}
		return "", errors.Join(ErrUnsettled, err)
	}
	if err = l.Journal.settlePublication(state); err != nil {
		l.active = false
		return "", err
	}
	l.active = true
	l.memberEvent = ack
	l.lastPublish = now
	return ack, nil
}

// Heartbeat restarts the exact armed timer; it never cancels and allocates
// a replacement. State refresh uses the same original created_ts.
func (l *LegacyMembership) Heartbeat(ctx context.Context) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.active || l.delayID == "" || l.Current == nil || !l.Current() || ctx.Err() != nil || time.Now().After(l.deadline) {
		l.active = false
		return "", ErrUnsettled
	}
	now := time.Now()
	if err := l.Backend.RestartLegacyLeave(ctx, l.delayID); err != nil {
		l.active = false
		return "", err
	}
	l.deadline = now.Add(l.DelayedTimeout * 3 / 4)
	if now.Sub(l.lastPublish) >= legacyLifetime/2 {
		current, cancel := context.WithDeadline(ctx, l.deadline)
		defer cancel()
		return l.publish(current)
	}
	return l.memberEvent, nil
}

func (l *LegacyMembership) Leave(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.claimed {
		return nil
	}
	l.active = false
	err := Recover(ctx, l.Journal, l.Backend, l.Owner)
	if err == nil {
		l.claimed = false
	}
	return err
}

// Receipt is the exact, acknowledged current local legacy publication.
// The original timestamp stays pinned across heartbeats and state refreshes.
type MembershipReceipt struct {
	Event     string
	CreatedMS uint64
	ExpiresAt time.Time
}

// Latest does not assert authoritative room visibility or remote key readiness.
func (l *LegacyMembership) Latest(now time.Time) (MembershipReceipt, bool) {
	if l == nil {
		return MembershipReceipt{}, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.active || l.memberEvent == "" || l.started.UnixMilli() <= 0 || !now.Before(l.deadline) ||
		l.Current == nil || !l.Current() {
		return MembershipReceipt{}, false
	}
	return MembershipReceipt{Event: l.memberEvent, CreatedMS: uint64(l.started.UnixMilli()), ExpiresAt: l.deadline}, true
}
