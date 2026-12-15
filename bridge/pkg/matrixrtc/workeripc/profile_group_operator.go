//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
)

// sameExistingGroupPublishers permits a canonical WhatsApp account's
// mobile/desktop device to change, but cannot introduce a new Matrix ghost
// that missed the past encrypted RTC events. The fresh roster still
// requires a valid exact device and participant binding at preflight.
func sameExistingGroupPublishers(a, b []rtcwire.ParticipantBinding) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	known := make(map[string]string, len(a))
	for _, binding := range a {
		canonical, ok := CanonicalGroupProviderUser(binding.Device)
		if !ok || known[binding.GhostMXID] != "" && known[binding.GhostMXID] != canonical {
			return false
		}
		known[binding.GhostMXID] = canonical
	}
	for _, binding := range b {
		canonical, ok := CanonicalGroupProviderUser(binding.Device)
		if !ok || known[binding.GhostMXID] != canonical {
			return false
		}
	}
	return true
}

// ProfiledGroupOperator configures the opt-in Go call's live controller.
// It recognizes only the existing registry and a separate exact provider
// binding authority; a proposal does not authorize a child account.
func (r *GoProfileRegistry) ProfiledGroupOperator(lookup func(context.Context, GroupPublisherPrincipal) (GroupPublisherApproval, error)) GoProfileGroupOperatorFactory {
	if r == nil || lookup == nil {
		return nil
	}
	return func(task context.Context, req rtcwire.Message, grant GoBridgeRoomGrant, room *JoinedGoRoom, old AdmittedGoMedia) (*GroupWireOperator, error) {
		if task == nil || task.Err() != nil || room == nil || !room.Live() || room.plan.handover == nil || !req.Group ||
			req.GhostMXID != req.BridgeBotMXID || !grant.matches(requestRoute(req)) || old.Current == nil || !old.Current() || len(old.peerOffers) == 0 {
			return nil, ErrIndependentGroupUnavailable
		}
		fence := room.plan.handover
		active := func() bool { return room.groupTransportOwnerLive() && fence.ownsController() && grant.Current() }
		var previous []rtcwire.ParticipantBinding
		var retainedClose func() error
		var retiredHistory, latestRetirement []*prepared.LocalStickyDeparture
		builder := func(lifetime context.Context, peer *rtcwire.Peer, broker *groupBroker) (*GroupTransition, error) {
			if broker == nil || broker.bind == nil || broker.ready == nil || broker.alive == nil || peer == nil || !broker.alive() {
				return nil, ErrIndependentGroupTransition
			}
			var beginRetirement func() (func(context.Context) error, error)
			hooks := GroupTransitionHooks{Current: func() bool { return active() && broker.alive() },
				Preflight: func(task context.Context, proposal rtcwire.Message) (any, error) {
					// Reserve time for a scope-checked DECLINE while the
					// untouched original pair still has authority.
					end, ok := task.Deadline()
					if !ok || !fence.pairMedia() && !fence.retiredPair() || fence.pairMedia() && !old.Current() {
						return nil, ErrIndependentGroupTransition
					}
					if len(previous) != 0 && !sameExistingGroupPublishers(previous, proposal.ParticipantBindings) &&
						(retainedClose == nil || room.receipt.Format == membership.MSC && len(latestRetirement) == 0) {
						return nil, ErrIndependentGroupTransition
					}
					job, stop := context.WithDeadline(task, end.Add(-3*time.Second))
					defer stop()
					return r.openGroupDirectory(job, lifetime, room, req, proposal, old, grant, lookup)
				},
				// The connected lane owner wraps this and physically
				// quiesces its old codec/send workers before staging.
				QuiesceAggregate: func(ctx context.Context) error {
					if ctx.Err() != nil || !fence.pairMedia() && !fence.retiredPair() {
						return ErrIndependentGroupTransition
					}
					return nil
				},
				Join: func(task, live context.Context, proposal rtcwire.Message, preflight any) (AdmittedGroupPublications, func() error, error) {
					var pubs AdmittedGroupPublications
					d, ok := preflight.(*verifiedGroupDirectory)
					if !ok || d == nil {
						return pubs, nil, ErrIndependentGroupTransition
					}
					admittingNew := len(previous) != 0 && !sameExistingGroupPublishers(previous, proposal.ParticipantBindings)
					j, e := d.join(task, live, room, old, proposal, retiredHistory, latestRetirement, admittingNew)
					if j == nil {
						d.cancel()
						return pubs, nil, errors.Join(ErrIndependentGroupTransition, e)
					}
					if e != nil {
						return pubs, j.close, e
					}
					rootFeed, rootGate := j.feeds[req.GhostMXID], j.gates[req.GhostMXID]
					root := d.profiles[req.GhostMXID].runtime
					children := make(map[string]ProfiledGroupChild, len(j.rooms))
					for u, joined := range j.rooms {
						children[u] = ProfiledGroupChild{Room: joined, Feed: j.feeds[u], Gate: j.gates[u], Register: d.profiles[u].runtime.routes.RegisterMedia}
					}
					var closePublications func() error
					pubs, closePublications, e = ActivateProfiledGroupChildren(task, live, ProfiledGroupSetup{
						Request: req, Proposal: proposal, Controller: rootGate, Children: children, Current: d.live,
						FeedbackPeer: peer, FFmpeg: root.config.FFmpeg, Bitrate: root.config.Bitrate,
						Owner: ProfiledGroupController{Room: room, Feed: rootFeed, Original: old, Register: root.routes.RegisterMedia,
							Quiesced: func(ctx context.Context) error {
								if ctx.Err() != nil || fence.current.Load().phase != groupStaging || !d.live() {
									return ErrIndependentGroupTransition
								}
								return nil
							},
							Opened: broker.opened,
							BindUplink: func(task, life context.Context, m AdmittedGoMedia, transport *groupControllerRecovery) (func() error, error) {
								return broker.bind(task, life, peer, rootGate, proposal.Generation, m, transport)
							},
						},
					})
					if closePublications == nil {
						return pubs, j.close, errors.Join(ErrIndependentGroupTransition, e)
					}
					// The publication owner has taken ownership of
					// child closures; j still owns the controller's
					// observer and separately authorized inbox routes.
					for u := range children {
						delete(j.feeds, u)
						delete(j.rooms, u)
					}
					var transferring bool // owned by this serial wire transition
					release := func() error {
						e := closePublications()
						if transferring {
							// Scope, cryptor and exact SDK alias are fenced
							// before the original-pair observer can release
							// another provider negotiation.
							j.routes.closeRoutes()
							return errors.Join(e, room.retireControllerGroupMedia(old))
						}
						return errors.Join(e, j.close())
					}
					if e != nil || pubs.continuity == nil {
						return pubs, release, errors.Join(ErrIndependentGroupTransition, e)
					}
					continuous := pubs.continuity
					pubs.continuity = func() bool { return continuous() && broker.alive() }
					if retainedClose != nil {
						if e = retainedClose(); e != nil {
							retainedClose = nil
							return pubs, release, e
						}
						retainedClose = nil
					}
					previous = slices.Clone(proposal.ParticipantBindings)
					beginRetirement = func() (func(context.Context) error, error) {
						stage, cancel := context.WithTimeout(lifetime, 56*time.Second)
						var observed atomic.Pointer[admission.GroupRetirement]
						owner := func() bool {
							if proof := observed.Load(); proof != nil {
								return proof.Live(time.Now())
							}
							return stage.Err() == nil && root.Live() && grant.Current()
						}
						onlyPair := func() bool {
							proof := observed.Load()
							return proof != nil && proof.OnlyOriginalPair(time.Now())
						}
						if !fence.beginRetirement(stage, owner, onlyPair) {
							cancel()
							return nil, ErrIndependentGroupTransition
						}
						proof, e := rootFeed.BeginProviderRetirement(proposal.Generation, rootGate)
						if e != nil || proof == nil {
							fence.retire()
							cancel()
							return nil, errors.Join(ErrIndependentGroupTransition, e)
						}
						observed.Store(proof)
						transferring = true
						cleanup := func() error { cancel(); return j.close() }
						context.AfterFunc(lifetime, func() { _ = cleanup() })
						retainedClose = cleanup
						return func(wait context.Context) error {
							for wait.Err() == nil && stage.Err() == nil && fence.ownsController() {
								if onlyPair() {
									at := time.Now()
									latestRetirement = nil
									retiredHistory = slices.DeleteFunc(retiredHistory, func(d *prepared.LocalStickyDeparture) bool { return !d.Relevant(at) })
									if room.receipt.Format == membership.MSC {
										for _, child := range children {
											withdrawn := child.Room.membership.ConfirmedStickyWithdrawal()
											seal, e := withdrawn.SealForRetiredFeed(proof, child.Room.LocalPeer(), at)
											if e != nil || seal == nil {
												fence.retire()
												return errors.Join(ErrIndependentGroupTransition, e)
											}
											latestRetirement = append(latestRetirement, seal)
										}
									}
									if len(retiredHistory)+len(latestRetirement) > 32 {
										fence.retire()
										return ErrIndependentGroupTransition
									}
									retiredHistory = append(retiredHistory, latestRetirement...)
									if proof.ReserveNextOffer(at) {
										return nil
									}
									break
								}
								if !waitHumanAudio(wait, 35*time.Millisecond) {
									break
								}
							}
							fence.retire()
							return errors.Join(ErrIndependentGroupTransition, wait.Err(), stage.Err())
						}, nil
					}
					return pubs, release, nil
				}, AfterReady: broker.ready,
				BeginRetirement: func() (func(context.Context) error, error) {
					if beginRetirement == nil {
						return nil, ErrIndependentGroupTransition
					}
					return beginRetirement()
				},
			}
			return NewGroupTransition(lifetime, req.CallID, hooks)
		}
		return &GroupWireOperator{CallID: req.CallID, Current: active, profiled: builder}, nil
	}
}
