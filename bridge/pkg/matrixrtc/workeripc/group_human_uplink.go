//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type groupConnectedUplink struct {
	callID            string
	current           func() bool
	video             atomic.Pointer[GoHumanVideo]
	open              chan struct{}
	opened            atomic.Bool
	providerConfirmed atomic.Bool
	failed            atomic.Bool
	control           atomic.Pointer[func() bool]
}

func (u *groupConnectedUplink) afterReady(ctx context.Context, peer *rtcwire.Peer) error {
	if ctx.Err() != nil || !u.current() || u.failed.Load() || !u.opened.CompareAndSwap(false, true) {
		return ErrIndependentGroupTransition
	}
	if u.video.Load() != nil {
		// The decoder must discard the old camera/screen stream before it
		// sees a frame or control from the replacement uplink.
		sent, e := peer.SendContextIfCurrent(ctx, rtcwire.Message{Type: "matrix_video_stop", CallID: u.callID, Group: true}, u.current)
		if e != nil || !sent {
			u.failed.Store(true)
			return errors.Join(ErrIndependentGroupTransition, e)
		}
	}
	close(u.open)
	return nil
}

func (u *groupConnectedUplink) inviteCurrent() bool {
	f := u.control.Load()
	if f == nil || !(*f)() {
		return false
	}
	select {
	case <-u.open:
		return true
	default:
		return false
	}
}

func (u *groupConnectedUplink) feedback() {
	if !u.current() || !u.opened.Load() || u.failed.Load() {
		return
	}
	if v := u.video.Load(); v != nil {
		v.KeyFrame()
	}
}

// bind prepares only the original human's two encrypted uplinks, on the
// same admitted SFU flow. The new key scope is used; neither old keys nor
// the older source generation can authorize a packet after handover.
func (u *groupConnectedUplink) bind(task, lifetime context.Context, c GoConnectedRoomConfig, dst *rtcwire.Peer,
	gate *admission.GroupGate, epoch uint64, m AdmittedGoMedia, transport *groupControllerRecovery, lastVideo func() uint64) (func() error, error) {
	if task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil || gate == nil || dst == nil ||
		m.Scope == nil || m.Current == nil || !m.Current() || transport == nil || !transport.matches(m) {
		return nil, ErrIndependentGroupTransition
	}
	var human mediakey.Binding
	for _, p := range m.Peers {
		if p.User == c.Human.User && p.Device == c.Human.Device && p.Member == c.Human.Member &&
			p.LegacyJoinedMS == c.Human.LegacyJoinedMS && p.Room == c.Human.Room && p.Slot == c.Human.Slot && p.Format == c.Human.Format {
			human = p
			break
		}
	}
	if human.User == "" {
		return nil, ErrIndependentGroupTransition
	}
	proof := admission.Peer{User: human.User, Device: human.Device, Member: human.Member, JoinMS: human.LegacyJoinedMS}
	raw, e := gate.TransportOffers(epoch, proof)
	if e != nil || len(c.Media.peerOffers) == 0 || !admission.SameTransportOffers(c.Media.peerOffers, raw) {
		return nil, errors.Join(ErrIndependentGroupTransition, e)
	}
	allowed, e := c.Joined.plan.Policy.ResolvePeerLiveKit(raw, human.User)
	if e != nil {
		return nil, e
	}
	switch c.HumanFlow {
	case focus.MSC4195:
		allowed.Legacy, allowed.LegacyTarget = false, focus.Target{}
	case focus.LegacyOpenID:
		allowed.Modern, allowed.ModernTarget = false, focus.Target{}
	default:
		return nil, ErrIndependentGroupTransition
	}
	route, e := c.Joined.resolvePeerReceive(task, m.Scope, human, allowed, m.Current, m.matrixCurrent)
	if e != nil || route.flow != c.HumanFlow {
		return nil, errors.Join(ErrIndependentGroupTransition, e)
	}
	current := func() bool { return m.Current() && route.matches() && m.Scope.PeerKeyReady(human) }
	wait := time.NewTicker(20 * time.Millisecond)
	defer wait.Stop()
	for !current() && task.Err() == nil && m.Current() {
		select {
		case <-task.Done():
		case <-wait.C:
		}
	}
	if !current() || task.Err() != nil {
		return nil, ErrIndependentGroupTransition
	}
	type humanTransport struct {
		room  *sfuroom.Room
		media AdmittedGoMedia
	}
	var active atomic.Pointer[humanTransport]
	active.Store(&humanTransport{route.room, m})
	request := func(a *humanTransport) sfuroom.ManifestRequest {
		return sfuroom.ManifestRequest{Peer: human, Flow: route.flow, Current: a.media.Current}
	}
	observe := func() (sfuroom.PeerManifest, error) {
		a := active.Load()
		return a.room.ObservePeerManifest(a.media.Scope, request(a))
	}
	before, e := observe()
	if e != nil || before.ParticipantSID == "" {
		return nil, errors.Join(ErrIndependentGroupTransition, e)
	}
	makeLanes := func(sequence uint64) (groupHumanLanes, error) {
		mic, err := c.Joined.NewHumanMicrophone(c.Request.CallID, active.Load().media, human, route.flow, c.Bitrate)
		if err != nil {
			return groupHumanLanes{}, err
		}
		lanes := groupHumanLanes{mic: mic}
		if c.Request.Video {
			camera, err := c.Joined.NewHumanVideo(c.Request.CallID, c.FFmpeg, active.Load().media, human, route.flow, true, 1)
			if err != nil {
				return groupHumanLanes{}, err
			}
			camera.sequence.Store(sequence)
			lanes.video = camera
		}
		return lanes, nil
	}
	var sequence uint64
	if c.Request.Video {
		if lastVideo == nil {
			return nil, ErrIndependentGroupTransition
		}
		sequence = lastVideo()
	}
	lanes, e := makeLanes(sequence)
	if e != nil {
		return nil, e
	}
	if lanes.video != nil && !u.video.CompareAndSwap(nil, lanes.video) {
		return nil, ErrIndependentGroupTransition
	}
	life, stop := context.WithCancel(lifetime)
	var all sync.WaitGroup
	start := func(run func() error) {
		all.Go(func() {
			select {
			case <-life.Done():
				return
			case <-u.open:
			}
			if err := run(); err != nil && life.Err() == nil {
				u.failed.Store(true)
				stop()
			}
		})
	}
	matrixCurrent := func() bool { return life.Err() == nil && u.current() && m.matrixCurrent() && !u.failed.Load() }
	stable := func() bool { return matrixCurrent() && active.Load().media.Current() }
	exact := func(sid string) bool {
		a := active.Load()
		return stable() && a.media.Scope.PeerKeyReady(human) && a.room.PeerSIDCurrent(a.media.Scope, request(a), sid)
	}
	physicalLost := func() bool { return transport.current() && c.Joined.hasRecoverablePairTransport(route.flow) }
	restore := func(task context.Context) error {
		fresh, e := transport.recover(task, route.flow)
		if e != nil {
			return e
		}
		receive := c.Joined.receiveRoom(route.flow)
		if receive == nil || !receive.Usable() || !fresh.Current() {
			return ErrIndependentGroupTransition
		}
		active.Store(&humanTransport{receive, fresh})
		return nil
	}
	rotate := func(ctx context.Context) error {
		return c.Joined.RunSenderRotation(ctx, func(commit func() error) error {
			if !stable() {
				return ErrIndependentGroupTransition
			}
			return commit()
		})
	}
	start(func() error {
		return u.superviseHuman(life, dst, before.ParticipantSID, lanes, matrixCurrent, stable, observe, exact, makeLanes, physicalLost, restore, rotate)
	})
	return func() error {
		stop()
		all.Wait()
		return nil
	}, nil
}

type groupHumanLanes struct {
	mic   *GoHumanMicrophone
	video *GoHumanVideo
}

// superviseHuman retires only the human uplink generation when the same
// verified Matrix device loses/replaces its remote physical participant.
// Provider group publication and child lanes keep their original epoch.
func (u *groupConnectedUplink) superviseHuman(ctx context.Context, dst *rtcwire.Peer, sid string, lanes groupHumanLanes,
	matrixCurrent, stable func() bool, observe func() (sfuroom.PeerManifest, error), exact func(string) bool,
	makeLanes func(uint64) (groupHumanLanes, error), physicalLost func() bool, restore, rotate func(context.Context) error) error {
	for ctx.Err() == nil && stable() {
		here := sid
		run, stop := context.WithCancel(ctx)
		var interrupted atomic.Bool
		forward := func() bool {
			if run.Err() != nil || interrupted.Load() {
				return false
			}
			if !exact(here) {
				if stable() {
					seen, err := observe()
					if groupRemoteNeedsReplacement(here, seen, err, nil) {
						interrupted.Store(true)
					}
				}
				return false
			}
			return !interrupted.Load()
		}
		u.control.Store(&forward)
		result := make(chan error, 3)
		go func() { result <- lanes.mic.Forward(run, dst, forward) }()
		go func() { result <- rotate(run) }()
		workers := 2
		if lanes.video != nil {
			workers++
			go func() { result <- lanes.video.Forward(run, dst, forward) }()
		}
		end := <-result
		stop() // old controls, rotation, and media grants stop before any new key
		for range workers - 1 {
			if other := <-result; !errors.Is(other, context.Canceled) {
				end = errors.Join(end, other)
			}
		}
		if ctx.Err() != nil || !matrixCurrent() || !u.providerConfirmed.Load() {
			return errors.Join(ErrIndependentGroupTransition, ctx.Err(), end)
		}
		var replacePhysical func(context.Context) error
		if physicalLost() {
			replacePhysical = restore
		} else {
			seen, err := observe()
			if interrupted.Load() {
				end = errors.Join(end, sfuroom.ErrPeerAbsent)
			}
			if !groupRemoteNeedsReplacement(here, seen, err, end) {
				return errors.Join(ErrIndependentGroupTransition, err, end)
			}
		}
		redial, cancel := context.WithTimeout(ctx, pairRecoveryBudget)
		newSID, replacement, err := u.resumeHuman(redial, dst, lanes, matrixCurrent, stable, observe, exact, makeLanes, replacePhysical)
		cancel()
		if err != nil {
			return err
		}
		sid, lanes = newSID, replacement
	}
	return errors.Join(ErrIndependentGroupTransition, ctx.Err())
}

func groupRemoteNeedsReplacement(oldSID string, observation sfuroom.PeerManifest, observed, end error) bool {
	return errors.Is(observed, sfuroom.ErrPeerAbsent) ||
		observed == nil && observation.ParticipantSID != "" &&
			(observation.ParticipantSID != oldSID || errors.Is(end, sfuroom.ErrPeerAbsent))
}

func (u *groupConnectedUplink) resumeHuman(ctx context.Context, dst *rtcwire.Peer, retired groupHumanLanes,
	matrixCurrent, stable func() bool, observe func() (sfuroom.PeerManifest, error), exact func(string) bool,
	makeLanes func(uint64) (groupHumanLanes, error), replacePhysical func(context.Context) error) (string, groupHumanLanes, error) {
	budget, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	sent, err := dst.SendContextIfCurrent(budget, rtcwire.Message{Type: "matrix_audio_mute", CallID: u.callID}, matrixCurrent)
	var seq uint64
	if sent && err == nil && retired.video != nil {
		seq = retired.video.sequence.Load()
		sent, err = dst.SendContextIfCurrent(budget, rtcwire.Message{Type: "matrix_video_stop", CallID: u.callID, Group: true}, matrixCurrent)
	}
	cancel()
	if err != nil || !sent {
		return "", groupHumanLanes{}, errors.Join(ErrIndependentGroupTransition, err)
	}
	if replacePhysical != nil {
		if err := replacePhysical(ctx); err != nil {
			return "", groupHumanLanes{}, errors.Join(ErrIndependentGroupTransition, err)
		}
	}
	next, err := (peerReappearance{current: stable, observe: observe}).wait(ctx)
	if err != nil || !exact(next.ParticipantSID) {
		return "", groupHumanLanes{}, errors.Join(ErrIndependentGroupTransition, err)
	}
	replacement, err := makeLanes(seq)
	if err != nil || !exact(next.ParticipantSID) || ctx.Err() != nil {
		return "", groupHumanLanes{}, errors.Join(ErrIndependentGroupTransition, err, ctx.Err())
	}
	u.video.Store(replacement.video)
	return next.ParticipantSID, replacement, nil
}
