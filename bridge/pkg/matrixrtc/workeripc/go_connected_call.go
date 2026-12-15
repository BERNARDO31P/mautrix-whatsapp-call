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

// GoVideoLanes must be initialized from the same verified call and use the
// per-frame fences. This adapter refuses a video call without both directions.
type GoVideoLanes struct {
	Ready         func() bool
	AfterAnswer   func() error
	Receiving     func(context.Context, *rtcwire.Peer, func() bool) error
	Provider      func(context.Context, rtcwire.Message, func() bool) error
	ProviderGap   func(context.Context, func() bool) error
	Close         func() error
	groupSequence func() uint64
	seedSequence  func(uint64)
	wireStarted   func() bool
}

type GoConnectedRoomConfig struct {
	Request   rtcwire.Message
	Joined    *JoinedGoRoom
	Media     AdmittedGoMedia
	Human     mediakey.Binding
	HumanFlow focus.Flow
	Initial   EarlyMediaState
	FFmpeg    string
	Bitrate   int
	// Upstream approval is separately obtained by the owning adapter.
	// On incoming calls it must identify the exact invited user/device,
	// explicit acceptance, and current correlated membership.
	PickupCurrent    func() bool
	RecoveryCurrent  func() bool                              // exact Matrix consent, independent of the old SFU connection
	recoveryAudience func(context.Context, func() bool) error // private call-link room, checked before transport and key distribution
	resuming         bool
	recoverySID      string
	Video            *GoVideoLanes
	GroupOperator    *GroupWireOperator
	InviteLookup     func(context.Context, func() bool) error
}

type GoConnectedRoomCall struct {
	req              rtcwire.Message
	config           GoConnectedRoomConfig
	answered         atomic.Bool
	peerInterrupted  atomic.Bool
	room             *JoinedGoRoom
	mic              *GoProviderMicrophone
	human            *GoHumanMicrophone
	probe            *GoPickupProbe
	video            *GoVideoLanes
	media            connectedMedia
	closed           atomic.Bool
	started          atomic.Bool
	aggregateStopped atomic.Bool
	once             sync.Once
	closeErr         error
}

var _ ConnectedCall = (*GoConnectedRoomCall)(nil)

// PrepareGoConnectedRoom returns the partially owned call even when setup
// fails. It does not answer the gateway or forward any caller media.
func PrepareGoConnectedRoom(task context.Context, c GoConnectedRoomConfig) (*GoConnectedRoomCall, error) {
	if task == nil || task.Err() != nil || c.Joined == nil || !c.Joined.Live() || c.Media.Scope == nil ||
		c.Media.Current == nil || !c.Media.Current() || c.PickupCurrent == nil || !c.PickupCurrent() ||
		(c.Request.Type != "incoming" && c.Request.Type != "outgoing") || !validCall(c.Request) ||
		c.Human.User != c.Request.ExpectedUserMXID || (c.Request.ExpectedDevice != "" && c.Human.Device != c.Request.ExpectedDevice) ||
		c.Human.Room != c.Request.RoomID || c.Human.Slot != c.Request.SlotID || c.Request.GhostMXID != c.Media.Local.User {
		return nil, ErrConnectedMedia
	}
	if (c.Request.Video || c.Video != nil) && (c.Video == nil || c.Video.Ready == nil || c.Video.Receiving == nil ||
		c.Video.Provider == nil || c.Video.ProviderGap == nil || c.Video.Close == nil) {
		return nil, ErrConnectedMedia
	}
	if c.GroupOperator != nil && (!c.Request.Group || c.Request.BridgeBotMXID == "" || c.Request.GhostMXID != c.Request.BridgeBotMXID ||
		c.GroupOperator.CallID != c.Request.CallID || c.GroupOperator.NewTransition == nil && c.GroupOperator.profiled == nil || c.GroupOperator.Current == nil) {
		return nil, ErrIndependentGroupTransition
	}
	s := &GoConnectedRoomCall{req: c.Request, room: c.Joined, config: c}
	if !c.Request.Video && !c.resuming {
		// A voice answer cannot synthesize an upgrade from early media.
		// Use only the current connected gateway's later confirmation.
		c.Initial.VideoStateKnown = false
	}
	if c.Video != nil {
		video := *c.Video
		s.video = &video
	}
	fence := c.Joined.plan.handover
	room := c.Joined.receiveRoom(c.HumanFlow)
	if room == nil {
		return s, ErrConnectedMedia
	}
	current := func() bool {
		if s.closed.Load() || !c.Joined.Live() || fence != nil && !fence.pairMedia() || s.peerInterrupted.Load() {
			return false
		}
		if !c.Media.Current() {
			// Latch *observed* exact absence, not ordinary mute, invalid
			// manifests or lost Matrix authorization. Even if the same
			// peer returns immediately, old queue grants cannot revive.
			if s.answered.Load() && c.GroupOperator == nil && c.RecoveryCurrent != nil {
				_, absent := room.ObservePeerManifest(c.Media.Scope, sfuroom.ManifestRequest{
					Peer: c.Human, Flow: c.HumanFlow, Current: c.RecoveryCurrent,
				})
				if errors.Is(absent, sfuroom.ErrPeerAbsent) {
					s.peerInterrupted.Store(true)
				}
			}
			return false
		}
		return !s.peerInterrupted.Load() && c.Media.Scope.PeerKeyReady(c.Human)
	}

	proof := func() bool { return current() && c.PickupCurrent() }
	for task.Err() == nil && c.PickupCurrent() && c.Media.Current() && c.Joined.Live() && !proof() {
		if !waitHumanAudio(task, 25*time.Millisecond) {
			break
		}
	}
	if !proof() || task.Err() != nil {
		return s, ErrUnverifiedPickup
	}
	var err error
	s.mic, err = c.Joined.NewProviderMicrophone(c.Request.CallID, c.Media, c.Bitrate)
	if err != nil {
		return s, err
	}
	s.human, err = c.Joined.NewHumanMicrophone(c.Request.CallID, c.Media, c.Human, c.HumanFlow, c.Bitrate)
	if err != nil {
		return s, err
	}
	muted := c.Initial.AudioMuteKnown && c.Initial.AudioMuted
	if err = s.mic.Apply(task, muted, proof); err != nil {
		return s, err
	}
	localReady := func() bool { return s.mic.Ready(muted) && (!c.Request.Video || s.video.Ready()) }
	for proof() && !localReady() && waitHumanAudio(task, 20*time.Millisecond) {
	}
	if !proof() || task.Err() != nil || !localReady() {
		return s, ErrUnverifiedPickup
	}
	s.probe, err = ProbeGoPickup(task, GoPickupProbeConfig{Room: room, Scope: c.Media.Scope, Peer: c.Human, Flow: c.HumanFlow,
		FFmpeg: c.FFmpeg, Current: proof, LocalPublications: localReady, WarmLocal: func(ctx context.Context) error {
			if muted {
				return nil
			}
			raw, e := rtcwire.EncodePCM(make([]float32, rtcwire.AudioSamples))
			if e != nil {
				return e
			}
			return s.mic.Push(ctx, rtcwire.Message{Type: "whatsapp_audio", CallID: c.Request.CallID, Data: raw}, proof)
		}})
	if err != nil {
		return s, err
	}
	s.media = connectedMedia{call: c.Request.CallID, current: current, startProof: s.probe.Current,
		answerAlreadySent: c.Request.Type == "incoming" || c.resuming, markAnswered: func() { s.answered.Store(true) }, initial: c.Initial, beforeForward: s.probe.Close, rekey: c.Joined.RunSenderRotation,
		audio: s.mic.Push, audioState: s.mic.Apply, uplink: s.human.Forward}
	if s.video != nil {
		s.media.beforeForward = func() error {
			if e := s.probe.Close(); e != nil {
				return e
			}
			if s.video.AfterAnswer != nil {
				return s.video.AfterAnswer()
			}
			return nil
		}
		s.media.video, s.media.videoGap = s.video.Provider, s.video.ProviderGap
		s.media.uplink = func(ctx context.Context, peer *rtcwire.Peer, current func() bool) error {
			ctx, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 2)
			go func() { done <- s.human.Forward(ctx, peer, current) }()
			go func() { done <- s.video.Receiving(ctx, peer, current) }()
			first := <-done
			stop()
			other := <-done
			if errors.Is(other, context.Canceled) {
				other = nil
			}
			return errors.Join(first, other)
		}
	}
	var groupSwitch atomic.Pointer[groupConnectedUplink]
	if c.Request.Group && c.InviteLookup != nil && fence != nil && c.Request.Type == "outgoing" {
		s.media.inviteLookup = c.InviteLookup
		s.media.inviteWitness = func() func() bool {
			state := fence.current.Load()
			switch state.phase {
			case groupPair:
				return func() bool { return fence.current.Load() == state && current() }
			case groupActive:
				u := groupSwitch.Load()
				if u == nil {
					return nil
				}
				return func() bool {
					return fence.current.Load() == state && groupSwitch.Load() == u && u.inviteCurrent()
				}
			default:
				return nil
			}
		}
	}
	if c.GroupOperator != nil {
		operator := *c.GroupOperator
		if fence != nil {
			s.media.pairLanes = newConnectedPairLanes()
			s.media.ownership = func() bool {
				return !s.closed.Load() && c.Joined.groupTransportOwnerLive() && fence.ownsController()
			}
			upstream := operator.Current
			operator.Current = func() bool { return s.media.ownership() && upstream() }
		}
		var lastGroupVideo uint64 // owned by the serialized gateway operator
		var previousVideo func() uint64
		base := operator
		if base.profiled != nil {
			if fence == nil {
				return s, ErrIndependentGroupTransition
			}
			if s.video != nil {
				previousVideo = s.video.groupSequence
				if previousVideo == nil {
					return s, ErrIndependentGroupTransition
				}
			}
			s.media.groupFeedback = func() {
				if live := groupSwitch.Load(); live != nil {
					live.feedback()
				}
			}
		}
		operator.NewTransition = nil
		operator.profiled = func(ctx context.Context, peer *rtcwire.Peer, _ *groupBroker) (*GroupTransition, error) {
			inner := base
			if inner.profiled != nil {
				if before := groupSwitch.Load(); before != nil {
					if h := before.video.Load(); h != nil {
						lastGroupVideo = max(lastGroupVideo, h.sequence.Load())
					}
				}
				uplink := &groupConnectedUplink{callID: c.Request.CallID, current: fence.groupMedia, open: make(chan struct{})}
				groupSwitch.Store(uplink)
				inner.broker = &groupBroker{
					bind: func(task, lifetime context.Context, dst *rtcwire.Peer, gate *admission.GroupGate, epoch uint64, media AdmittedGoMedia, transport *groupControllerRecovery) (func() error, error) {
						return uplink.bind(task, lifetime, c, dst, gate, epoch, media, transport, func() uint64 {
							if previousVideo == nil {
								return lastGroupVideo
							}
							return max(previousVideo(), lastGroupVideo)
						})
					},
					ready: uplink.afterReady, opened: func() { uplink.providerConfirmed.Store(true) }, alive: func() bool { return !uplink.failed.Load() },
				}
			}
			next, e := inner.transition(ctx, peer)
			if e != nil || next == nil {
				return next, e
			}
			original := next.hooks.QuiesceAggregate
			next.hooks.QuiesceAggregate = func(ctx context.Context) error {
				if s.aggregateStopped.CompareAndSwap(false, true) {
					// The old aggregate cannot obtain a new lane generation
					// while the new group slot ownership is being settled.
					if s.media.pairLanes != nil {
						if e := s.media.pairLanes.quiesce(ctx); e != nil {
							return e
						}
					}
					if e := s.mic.Close(); e != nil {
						return e
					}
					if s.video != nil {
						if e := s.video.Close(); e != nil {
							return e
						}
					}
				} else if fence == nil || !fence.retiredPair() {
					return ErrIndependentGroupTransition
				}
				if e := original(ctx); e != nil {
					return e
				}
				if fence != nil && !fence.stage(ctx, s.aggregateStopped.Load) {
					return ErrIndependentGroupTransition
				}
				return nil
			}
			if fence != nil {
				join := next.hooks.Join
				next.hooks.Join = func(task, lifetime context.Context, proposal rtcwire.Message, ticket any) (AdmittedGroupPublications, func() error, error) {
					pubs, closeGroup, err := join(task, lifetime, proposal, ticket)
					if err != nil {
						fence.retire()
						return pubs, closeGroup, err
					}
					if !fence.activateGroup(task, pubs.continuity) {
						fence.retire()
						return pubs, closeGroup, ErrIndependentGroupTransition
					}
					return pubs, closeGroup, nil
				}
			}
			return next, nil
		}
		s.media.aggregate = func() bool { return !s.aggregateStopped.Load() }
		s.media.group = operator.Run
	}
	return s, nil
}

func (s *GoConnectedRoomCall) Run(ctx context.Context, ingress *GatewayIngress, peer *rtcwire.Peer) error {
	if s == nil || s.closed.Load() || !s.started.CompareAndSwap(false, true) || s.probe == nil {
		return ErrConnectedMedia
	}
	owner := s.pairRecoveryOwner(ctx, ingress)
	leg := s
	for {
		end := leg.media.run(ctx, ingress, peer)
		var next *GoConnectedRoomCall
		if leg.answered.Load() && ingress.Live() && ctx.Err() == nil &&
			!errors.Is(end, ErrGatewayProtocol) && !errors.Is(end, ErrGatewayBacklog) {
			next, end = leg.prepareRecoveredPair(ctx, ingress, peer, owner, end)
		}
		if leg != s {
			end = errors.Join(end, leg.closeMedia())
		}
		if next == nil {
			return end
		}
		if end != nil {
			return errors.Join(end, next.closeMedia())
		}
		leg = next
	}
}

func (s *GoConnectedRoomCall) closeMedia() error {
	var err error
	if s.probe != nil {
		err = errors.Join(err, s.probe.Close())
	}
	if s.video != nil {
		err = errors.Join(err, s.video.Close())
	}
	if s.mic != nil {
		err = errors.Join(err, s.mic.Close())
	}
	return err
}

// Close is bounded by the device transports' own request limits and uses
// the exact membership owner's detached cleanup deadline, not the lost call.
func (s *GoConnectedRoomCall) Close() error {
	if s == nil {
		return nil
	}
	s.closed.Store(true)
	s.once.Do(func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(s.room.ctx), 30*time.Second)
		defer stop()
		s.closeErr = errors.Join(s.closeMedia(), s.room.Close(cleanup))
	})
	return s.closeErr
}
