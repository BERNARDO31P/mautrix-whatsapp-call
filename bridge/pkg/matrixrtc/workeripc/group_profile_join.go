//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
)

type joinedGoGroup struct {
	directory *verifiedGroupDirectory
	routes    *groupRoomRoutes
	lifetime  context.Context
	feeds     map[string]*prepared.DeviceGroupFeed
	rooms     map[string]*JoinedGoRoom
	gates     map[string]*admission.GroupGate
	once      sync.Once
	err       error
}

func (j *joinedGoGroup) close() error {
	j.once.Do(func() {
		j.directory.cancel()
		for _, f := range j.feeds {
			f.Close()
		}
		bound, cancel := context.WithTimeout(context.WithoutCancel(j.lifetime), 30*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		results := make(chan error, len(j.rooms))
		for _, r := range j.rooms {
			wg.Go(func() { results <- r.Close(bound) })
		}
		wg.Wait()
		close(results)
		for e := range results {
			j.err = errors.Join(j.err, e)
		}
		if j.routes != nil {
			j.routes.closeRoutes()
		}
	})
	return j.err
}

// join is called only in the no-media handover phase. Child room membership,
// token authority and observation are owned by the actual dedicated profiles.
func (d *verifiedGroupDirectory) join(task, lifetime context.Context, ctl *JoinedGoRoom, old AdmittedGoMedia, proposal rtcwire.Message,
	allDepartures, latestDepartures []*prepared.LocalStickyDeparture, admittingNew bool) (*joinedGoGroup, error) {
	if task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil || ctl == nil || !ctl.Live() ||
		ctl.plan.handover == nil || ctl.plan.handover.current.Load().phase != groupStaging || !d.live() || len(old.Peers) != 1 || len(old.devices) != 1 ||
		old.Peers[0].User != d.req.ExpectedUserMXID || proposal.CallID != d.req.CallID {
		return nil, ErrIndependentGroupTransition
	}
	j := &joinedGoGroup{directory: d, lifetime: lifetime, feeds: make(map[string]*prepared.DeviceGroupFeed), rooms: make(map[string]*JoinedGoRoom), gates: make(map[string]*admission.GroupGate)}
	var err error
	j.routes, err = d.reserveRoomRoutes(task)
	if err != nil {
		return j, err
	}
	var replacement *prepared.LocalStickyReplacement
	if ctl.receipt.Format == membership.MSC {
		if d.reentry && admittingNew {
			replacement, err = ctl.membership.RenewCertifiedGroupAudience(task, j.routes.plans[d.req.GhostMXID], old.devices[0], latestDepartures)
		} else if d.reentry {
			replacement, err = ctl.membership.RetainStickyAudience(task, j.routes.plans[d.req.GhostMXID], old.devices[0])
		} else {
			replacement, err = ctl.membership.SelectHumanAndExpandStickyAudience(task, j.routes.plans[d.req.GhostMXID], old.devices[0])
		}
		if err != nil || replacement == nil {
			return j, errors.Join(ErrIndependentGroupTransition, err)
		}
	}
	users := make([]string, 0, len(d.recipients))
	for _, p := range d.recipients {
		users = append(users, p.User)
	}
	job, abort := context.WithCancel(task)
	defer abort()
	type local struct {
		user  string
		room  *JoinedGoRoom
		feed  *prepared.DeviceGroupFeed
		epoch uint64
		err   error
	}
	finished := make(chan local, len(d.profiles))
	for user, member := range d.profiles {
		go func() {
			res := local{user: user}
			defer func() { finished <- res }()
			r := member.runtime
			res.epoch = r.generation.Add(1)
			if res.epoch == 0 {
				r.stop()
				res.err = ErrIndependentGroupTransition
				return
			}
			res.feed, res.err = r.config.Profile.OpenGroupFeed(job, d.ctx, prepared.DeviceGroupFeedPlan{
				Room: d.req.RoomID, Slot: d.req.SlotID, Format: ctl.receipt.Format, Epoch: res.epoch, SelectedUsers: users, State: r.config.State,
				StableSync: r.config.StableSync, Witness: d.live, LocalReplacement: replacement, LocalDepartures: allDepartures,
			})
			if res.err != nil || user == d.req.GhostMXID {
				return
			}
			target := ctl.plan.Membership.Target
			features, got, policy, e := r.config.Profile.DiscoverRTC(job, target.Flow, d.live)
			if e != nil || got != target || !features.StickyEvents || ctl.receipt.Format == membership.MSC && !features.ModernMembership ||
				ctl.receipt.Format == membership.RoomState && (!features.DelayedEvents || r.config.LegacyLeave == nil) {
				res.err = errors.Join(ErrIndependentGroupTransition, e)
				return
			}
			memberPlan := prepared.OwnedMembershipPlan{Format: ctl.receipt.Format, Room: d.req.RoomID, Slot: d.req.SlotID,
				Target: got, State: r.config.State, Video: ctl.plan.Membership.Video, StableMemberType: features.StableMemberType,
				LegacyJournal: r.config.LegacyLeave, LegacyDelayedLeave: 30 * time.Second, Current: d.live,
				CleanupCurrent: func() bool { return r.Live() && ctl.plan.Membership.CleanupCurrent() },
				RoomRecipients: j.routes.plans[user]}
			res.room, res.err = JoinPreparedRoom(job, d.ctx, PreparedRoomPlan{Profile: r.config.Profile, Membership: memberPlan, Policy: policy, Features: features.Features})
		}()
	}
	epochs := make(map[string]uint64, len(d.profiles))
	for range d.profiles {
		v := <-finished
		if v.feed != nil {
			j.feeds[v.user] = v.feed
		}
		if v.room != nil {
			j.rooms[v.user] = v.room
		}
		if v.err != nil {
			err = errors.Join(err, v.err)
			abort()
		}
		epochs[v.user] = v.epoch
	}
	if err != nil || task.Err() != nil || !d.live() {
		return j, errors.Join(ErrIndependentGroupTransition, err, task.Err())
	}
	peer := old.Peers[0]
	expected := admission.GroupConfig{CallID: d.req.CallID, Room: d.req.RoomID, Slot: d.req.SlotID, Format: ctl.receipt.Format, ProviderEpoch: proposal.Generation,
		Human:      admission.GroupMember{Peer: admission.Peer{User: peer.User, Device: peer.Device, Member: peer.Member, JoinMS: peer.LegacyJoinedMS}, Device: old.devices[0]},
		Controller: admission.GroupMember{Peer: ctl.LocalPeer(), Device: d.profiles[d.req.GhostMXID].device}}
	for _, b := range proposal.ParticipantBindings {
		child := j.rooms[b.GhostMXID]
		pin, ok := d.profiles[b.GhostMXID]
		if child == nil || !child.Live() || !ok {
			return j, ErrIndependentGroupTransition
		}
		expected.Ghosts = append(expected.Ghosts, admission.GroupGhostBinding{Participant: b.ParticipantID, ProviderDevice: b.Device,
			Ghost: admission.GroupMember{Peer: child.LocalPeer(), Device: pin.device}})
	}
	// Each feed independently captures the same membership and device pins.
	// Missing joins can settle within the handover deadline; not one child
	// receives media before every view and transport is proved.
	for len(j.gates) < len(d.profiles) && task.Err() == nil && d.live() {
		for user, feed := range j.feeds {
			if j.gates[user] != nil || !feed.Live() {
				continue
			}
			cfg := expected
			cfg.FeedEpoch = epochs[user]
			g, e := feed.Capture(cfg)
			if e == nil {
				j.gates[user] = g
			}
		}
		if len(j.gates) == len(d.profiles) || !waitHumanAudio(task, 35*time.Millisecond) {
			break
		}
	}
	if len(j.gates) != len(d.profiles) || task.Err() != nil || !d.live() {
		return j, errors.Join(ErrIndependentGroupTransition, task.Err())
	}
	return j, nil
}
