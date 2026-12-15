package workeripc

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

var ErrConnectedMedia = errors.New("admitted MatrixRTC media is no longer current")

const connectedMediaQueue = 8
const connectedFenceInterval = 100 * time.Millisecond

// connectedMedia switches the forwarding lanes on only after the actual
// outgoing answer write (or the Incoming owner already wrote its answer).
// None of its callbacks may consume gateway frames independently.
type mediaCutover func(commit func() error) error

type connectedMedia struct {
	call    string
	current func() bool
	// Optional separate non-media ownership during a fenced group cutover.
	// A nil guard keeps the original direct-call behavior.
	ownership         func() bool
	pairLanes         *connectedPairLanes
	groupFeedback     func()
	startProof        func() bool
	beforeForward     func() error
	rekey             func(context.Context, mediaCutover) error
	answerAlreadySent bool
	markAnswered      func()
	initial           EarlyMediaState
	audio             func(context.Context, rtcwire.Message, func() bool) error
	audioState        func(context.Context, bool, func() bool) error
	aggregate         func() bool
	video             func(context.Context, rtcwire.Message, func() bool) error
	videoGap          func(context.Context, func() bool) error
	uplink            func(context.Context, *rtcwire.Peer, func() bool) error
	// Optional group-only consumer. It owns group transaction and wire fences.
	group         func(context.Context, *rtcwire.Peer, <-chan rtcwire.Message) error
	inviteWitness func() func() bool
	inviteLookup  func(context.Context, func() bool) error
}

// connectedPairLanes is populated before group negotiation starts. Its
// quiescence fence cancels/waits for the old uplink and rekey workers before
// new authority can be handed to the group. It is never reused.
type connectedPairLanes struct {
	install chan struct{}
	stop    context.CancelFunc
	done    chan struct{}
}

func newConnectedPairLanes() *connectedPairLanes {
	return &connectedPairLanes{install: make(chan struct{})}
}

func (p *connectedPairLanes) quiesce(ctx context.Context) error {
	if ctx == nil {
		return ErrConnectedMedia
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.install:
	}
	p.stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		return ctx.Err()
	}
}

type admittedFrame struct {
	frame rtcwire.Message
	epoch uint64
}

type muteEpoch struct {
	revision uint64
	muted    bool
}

func (c connectedMedia) run(ctx context.Context, ingress *GatewayIngress, peer *rtcwire.Peer) error {
	if ctx == nil || peer == nil || ingress == nil || ingress.state() != ingressConnected ||
		c.call == "" || c.call != ingress.callID || c.current == nil || c.startProof == nil ||
		(c.inviteWitness == nil) != (c.inviteLookup == nil) || c.audio == nil || c.audioState == nil || c.uplink == nil || (c.video == nil) != (c.videoGap == nil) {
		return ErrConnectedMedia
	}
	ctx, stop := context.WithCancel(ctx)
	stopGateway := context.AfterFunc(ingress.Context(), stop)
	defer stopGateway()
	owner := c.ownership
	if owner == nil {
		owner = c.current
	}
	owned := func() bool { return ctx.Err() == nil && ingress.Live() && owner() }
	current := func() bool { return owned() && c.current() }
	if !current() || !c.startProof() {
		stop()
		return ErrConnectedMedia
	}
	if !c.answerAlreadySent {
		sent, err := peer.SendContextIfCurrent(ctx, rtcwire.Message{CallID: c.call, Type: "answer"}, func() bool {
			return current() && c.startProof()
		})
		if err != nil || !sent {
			stop()
			return errors.Join(ErrConnectedMedia, err)
		}
	}
	if c.markAnswered != nil {
		c.markAnswered()
	}
	if c.beforeForward != nil {
		if err := c.beforeForward(); err != nil {
			stop()
			return err
		}
	}
	if !current() {
		stop()
		return ErrConnectedMedia
	}
	audioQueue, videoQueue := make(chan admittedFrame, connectedMediaQueue), make(chan admittedFrame, connectedMediaQueue)
	var groupQueue *groupIngressBuffer
	if c.group != nil {
		groupQueue = newGroupIngressBuffer()
	}
	videoControl := make(chan rtcwire.Message, connectedMediaQueue)
	audioUpdate, videoUpdate := make(chan struct{}, 1), make(chan struct{}, 1)
	var audioState atomic.Pointer[muteEpoch]
	audioState.Store(&muteEpoch{1, c.initial.AudioMuteKnown && c.initial.AudioMuted})
	var videoEpoch, videoLoss atomic.Uint64
	videoEpoch.Store(1)
	var providerPaused atomic.Bool
	aggregate := func() bool { return c.aggregate == nil || c.aggregate() }
	var workers sync.WaitGroup
	var laneOnce sync.Once
	var laneError error
	spawn := func(f func() error) {
		workers.Go(func() {
			if err := f(); err != nil && ctx.Err() == nil {
				laneOnce.Do(func() { laneError = err; stop() })
			}
		})
	}
	pairCtx := ctx
	var rotating, uplinking sync.WaitGroup
	if c.pairLanes != nil {
		pairTask, stopPair := context.WithCancel(ctx)
		pairCtx = pairTask
		defer stopPair()
		c.pairLanes.stop = stopPair
		c.pairLanes.done = make(chan struct{})
	}
	defer func() { stop(); workers.Wait() }()
	pairCurrent := func() bool { return pairCtx.Err() == nil && current() }
	wasStopped := func(e error) error {
		if c.pairLanes != nil && pairCtx.Err() != nil && ctx.Err() == nil {
			// Intentional cancellation must not hide a distinct old-lane
			// failure; and a cancelled lane cannot cancel its parent.
			if errors.Is(e, context.Canceled) || errors.Is(e, ErrConnectedMedia) {
				return nil
			}
		}
		return e
	}
	wake := func(ch chan struct{}) {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	updateMute := func(muted *bool, force bool) {
		for {
			before := audioState.Load()
			after := before.muted
			if muted != nil {
				after = *muted
			}
			if before.muted == after && !force {
				return
			}
			if audioState.CompareAndSwap(before, &muteEpoch{before.revision + 1, after}) {
				break
			}
		}
		wake(audioUpdate)
	}
	if c.rekey != nil {
		rotating.Add(1)
		spawn(func() error {
			defer rotating.Done()
			return wasStopped(c.rekey(pairCtx, func(commit func() error) error {
				if !pairCurrent() || commit == nil || !providerPaused.CompareAndSwap(false, true) {
					return ErrConnectedMedia
				}
				// Immediately revoke any packet already held by an encoder,
				// even while it is waiting at the final transport fence.
				updateMute(nil, true)
				videoEpoch.Add(1)
				if e := commit(); e != nil {
					return e
				}
				// Advance a second time so any frames queued during the brief
				// cutover cannot use the fresh encoder's authority.
				updateMute(nil, true)
				videoEpoch.Add(1)
				videoLoss.Add(1)
				providerPaused.Store(false)
				wake(audioUpdate)
				wake(videoUpdate)
				return nil
			}))
		})
	}
	spawn(func() error {
		var applied uint64
		update := func() error {
			state := audioState.Load()
			if applied == state.revision {
				return nil
			}
			guard := func() bool { return current() && aggregate() && !providerPaused.Load() && audioState.Load() == state }
			if !guard() {
				return nil
			}
			err := c.audioState(ctx, state.muted, guard)
			if !guard() {
				return nil
			}
			if err == nil {
				applied = state.revision
			}
			return err
		}
		if err := update(); err != nil {
			return err
		}
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-audioUpdate:
				if err := update(); err != nil {
					return err
				}
			case f := <-audioQueue:
				if err := update(); err != nil {
					return err
				}
				guard := func() bool {
					state := audioState.Load()
					return current() && aggregate() && !providerPaused.Load() && !state.muted && f.epoch == state.revision
				}
				if guard() {
					if err := c.audio(ctx, f.frame, guard); err != nil && guard() {
						return err
					}
				}
			}
		}
	})
	if c.video != nil {
		spawn(func() error {
			applied := uint64(0)
			applyLoss := func() error {
				seen := videoLoss.Load()
				if seen == applied {
					return nil
				}
				guard := func() bool { return current() && aggregate() && !providerPaused.Load() && videoLoss.Load() == seen }
				if !guard() {
					return nil
				}
				err := c.videoGap(ctx, guard)
				if err == nil && guard() {
					applied = seen
					return nil
				}
				if !guard() {
					return nil
				}
				return err
			}
			control := func(m rtcwire.Message) error {
				if !owned() {
					return nil
				}
				if !aggregate() && m.Type == "whatsapp_video_keyframe" && c.groupFeedback != nil {
					c.groupFeedback()
					return nil
				}
				if !current() {
					return nil
				}
				if !aggregate() && m.Type != "whatsapp_video_keyframe" {
					return nil
				}
				return c.video(ctx, m, current)
			}
			drain := func() error {
				for range connectedMediaQueue {
					select {
					case m := <-videoControl:
						if e := control(m); e != nil {
							return e
						}
					default:
						return nil
					}
				}
				return nil
			}
			for {
				select {
				case <-ctx.Done():
					return nil
				case m := <-videoControl:
					if err := control(m); err != nil {
						return err
					}
				case <-videoUpdate:
					if err := applyLoss(); err != nil {
						return err
					}
				case f := <-videoQueue:
					if err := drain(); err != nil {
						return err
					}
					if err := applyLoss(); err != nil {
						return err
					}
					guard := func() bool { return current() && aggregate() && !providerPaused.Load() && f.epoch == videoEpoch.Load() }
					if guard() {
						if err := c.video(ctx, f.frame, guard); err != nil && guard() {
							return err
						}
					}
				}
			}
		})
	}
	uplinking.Add(1)
	spawn(func() error {
		defer uplinking.Done()
		return wasStopped(c.uplink(pairCtx, peer, pairCurrent))
	})
	if c.pairLanes != nil {
		spawn(func() error {
			rotating.Wait()
			uplinking.Wait()
			close(c.pairLanes.done)
			return nil
		})
		close(c.pairLanes.install)
	}
	var invites chan groupInviteRequest
	var inviteSlots chan struct{}
	if c.inviteWitness != nil {
		invites = make(chan groupInviteRequest, groupInviteCapacity)
		inviteSlots = make(chan struct{}, groupInviteCapacity)
		spawn(func() error { return runGroupInvites(ctx, peer, c.call, invites, inviteSlots, c.inviteLookup, owned) })
	}
	if groupQueue != nil {
		spawn(func() error { return groupQueue.run(ctx) })
		spawn(func() error { return c.group(ctx, peer, groupQueue.out) })
	}
	if c.video != nil && c.initial.VideoStateKnown {
		videoControl <- rtcwire.Message{Type: "whatsapp_video_state", CallID: c.call, State: c.initial.VideoState}
	}
	var err error
readFrames:
	for owned() {
		wait, expire := context.WithTimeout(ctx, connectedFenceInterval)
		var m rtcwire.Message
		m, err = ingress.Read(wait)
		expire()
		if errors.Is(err, context.DeadlineExceeded) && owned() {
			continue
		}
		if err != nil || !owned() {
			break
		}
		switch m.Type {
		case "whatsapp_audio_mute", "whatsapp_audio_unmute":
			muted := m.Type == "whatsapp_audio_mute"
			updateMute(&muted, false)
		case "whatsapp_audio":
			s := audioState.Load()
			if !s.muted && aggregate() && !providerPaused.Load() {
				// Real-time audio can lose a bounded packet under pressure;
				// control and terminal frames never queue behind this lane.
				select {
				case audioQueue <- admittedFrame{m, s.revision}:
				default:
				}
			}

		case "whatsapp_video_state", "whatsapp_video_keyframe":
			if c.video == nil {
				continue
			}
			if m.Type == "whatsapp_video_state" && (m.State == 0 || m.State == 1 || m.State == 6) {
				// Retire already queued frames immediately, even if the
				// separate video control lane is still closing the codec.
				videoEpoch.Add(1)
			}
			select {
			case videoControl <- m:
			default:
				err = ErrGatewayBacklog
				break readFrames
			}
		case "whatsapp_video":
			if c.video == nil || !aggregate() || providerPaused.Load() {
				continue
			}
			select {
			case videoQueue <- admittedFrame{m, videoEpoch.Load()}:
			default:
				videoEpoch.Add(1)
				videoLoss.Add(1)
				wake(videoUpdate)
			}

		case "group_check":
			if c.inviteWitness == nil {
				err = ErrGatewayProtocol
				break readFrames
			}
			proof := c.inviteWitness()
			if proof == nil || !proof() {
				// A staging or retiring generation is never an invitation authority.
				continue
			}
			select {
			case inviteSlots <- struct{}{}:
				invites <- groupInviteRequest{slices.Clone(m.Targets), proof, time.Now().Add(groupInviteBudget)}
			default:
				err = ErrGatewayBacklog
				break readFrames
			}
		case "whatsapp_participant_unavailable", "whatsapp_participant_roster", "whatsapp_participant_epoch",
			"whatsapp_participant_audio", "whatsapp_participant_video", "whatsapp_participant_state":
			if c.group == nil {
				err = ErrGatewayProtocol
				break readFrames
			}
			if err = groupQueue.submit(m); err != nil {
				break readFrames
			}
		default:
			err = ErrGatewayProtocol
			break readFrames
		}
	}
	stop()
	workers.Wait()
	if laneError != nil {
		return laneError
	}
	if !ingress.Live() {
		return ingress.failure()
	}
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return ErrConnectedMedia
}

// activateResumedPair is the final forwarding cutover after the fresh probe.
// The authenticated gateway still owns the original call and answer. No
// payload from its retired queue can reach this new media instance.
func activateResumedPair(ctx, task context.Context, ingress *GatewayIngress, pause *gatewaySuspension, media *connectedMedia, current func() bool) error {
	if ctx.Err() != nil || task.Err() != nil || !ingress.Live() || !current() ||
		media.startProof == nil || !media.startProof() {
		return ErrConnectedMedia
	}
	state, err := ingress.resumePairMedia(pause)
	if err != nil || task.Err() != nil || !current() {
		return errors.Join(ErrConnectedMedia, err, task.Err())
	}
	media.initial = state
	media.answerAlreadySent = true
	return nil
}
