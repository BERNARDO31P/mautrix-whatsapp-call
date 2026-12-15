//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"encoding/base64"
	"errors"
	"os/exec"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/leave"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/id"
)

var ErrGoProfileRuntime = errors.New("no active prepared Go device and independently approved bridge route")

// BridgeRoomRoute is the host's independently authorized connector mapping.
// A self-consistent socket message is not an authorization record.
type BridgeRoomRoute struct {
	Login, Ghost, Room, Slot, User, Device, Bot, Provider, Direction string
	Group                                                            bool
}
type GoBridgeRoomGrant struct {
	Route           BridgeRoomRoute
	IncomingDevices []string
	// BoundDevices carries the host's independently validated records for
	// this grant only. Wire requests cannot supply them. When nonempty no
	// device can fall back to the profile-wide cache.
	BoundDevices   []trust.ValidatedDevice
	Current        func() bool
	CleanupCurrent func() bool
}

// GoProfileGroupOperatorFactory is supplied only by a host which can authorize
// canonical provider-to-ghost bindings and perform the full controller
// handover. A raw roster proposal cannot enable it.
type GoProfileGroupOperatorFactory func(task context.Context, req rtcwire.Message, grant GoBridgeRoomGrant, room *JoinedGoRoom, media AdmittedGoMedia) (*GroupWireOperator, error)

type GoProfileRuntimeConfig struct {
	Profile          *prepared.GoDeviceProfile
	ValidatedDevices trust.Store
	State            crypto.StateStore
	Replay           ReplayBarrier
	LegacyLeave      *leave.Journal
	Slots            *SlotJournal
	SlotBackend      SlotBackend
	DeviceInboxDir   string
	// Unstable simplified sync remains the pinned deployable route unless
	// the host explicitly validated its stable route independently.
	StableSync    bool
	Authorize     func(context.Context, BridgeRoomRoute) (GoBridgeRoomGrant, error)
	GroupOperator GoProfileGroupOperatorFactory
	FFmpeg        string
	Bitrate       int
}

type GoProfileRuntime struct {
	config          GoProfileRuntimeConfig
	ctx             context.Context
	stop            context.CancelFunc
	inbox           *GoDeviceInboxOwner
	routes          *GoDeviceKeyRoutes
	generation      atomic.Uint64
	closed          atomic.Bool
	closeOnce       sync.Once
	closeErr        error
	videoVerified   atomic.Bool
	maintenanceDone chan struct{}
}

// OpenGoProfileRuntime only opens an already provisioned Go device's durable
// inbox. It never imports the Rust login, creates a Matrix device, or starts
// serving requests until a host explicitly binds its approved routes.
func OpenGoProfileRuntime(setup, lifetime context.Context, c GoProfileRuntimeConfig) (*GoProfileRuntime, error) {
	if setup == nil || setup.Err() != nil || lifetime == nil || lifetime.Err() != nil || c.Profile == nil || !c.Profile.Live() ||
		c.Replay == nil || c.State == nil || c.ValidatedDevices == nil || c.Authorize == nil {
		return nil, ErrGoProfileRuntime
	}
	if c.Bitrate == 0 {
		c.Bitrate = 32000
	}
	if c.Bitrate < 6000 || c.Bitrate > 128000 {
		return nil, ErrGoProfileRuntime
	}
	ctx, stop := context.WithCancel(lifetime)
	r := &GoProfileRuntime{config: c, ctx: ctx, stop: stop, routes: NewGoDeviceKeyRoutes()}
	inbox, e := OpenProfileInboxOwner(setup, ctx, c.Profile, c.DeviceInboxDir, c.StableSync, r.routes)
	if e != nil {
		stop()
		r.routes.Close()
		return nil, e
	}
	r.inbox = inbox
	r.maintenanceDone = make(chan struct{})
	id := c.Profile.Pin()
	go func() {
		defer close(r.maintenanceDone)
		maintainDeviceKeys(ctx, newKeyMaintenanceSchedule(keyMaintenanceDelay(id.User, id.Device)), func(task context.Context) error {
			return c.Profile.MaintainOneTimeKeys(task, 25)
		})
	}()
	return r, nil
}

func (r *GoProfileRuntime) Live() bool {
	return r != nil && !r.closed.Load() && r.ctx.Err() == nil && r.config.Profile.Live()
}

func (r *GoProfileRuntime) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		r.stop()
		if r.maintenanceDone != nil {
			<-r.maintenanceDone
		}
		if r.inbox != nil {
			r.closeErr = r.inbox.Close()
		}
		r.routes.Close()
	})
	return r.closeErr
}

func requestRoute(req rtcwire.Message) BridgeRoomRoute {
	return BridgeRoomRoute{Login: req.LoginID, Ghost: req.GhostMXID, Room: req.RoomID, Slot: req.SlotID, User: req.ExpectedUserMXID,
		Device: req.ExpectedDevice, Bot: req.BridgeBotMXID, Provider: req.Peer, Direction: req.Type, Group: req.Group}
}

func (g GoBridgeRoomGrant) matches(want BridgeRoomRoute) bool {
	known := g.Route
	// Incoming notification addresses a user, not a wildcard device. A host
	// may resolve an omitted device to one independently approved exact ID.
	if want.Direction == "incoming" && want.Device == "" {
		want.Device = known.Device
	}
	return known == want && known.Device != "" && known.Device != "*" && g.Current != nil && g.Current() && g.CleanupCurrent != nil && g.CleanupCurrent()
}

func (g GoBridgeRoomGrant) deviceAudience(want BridgeRoomRoute) ([]string, bool) {
	if !g.matches(want) {
		return nil, false
	}
	if len(g.IncomingDevices) == 0 {
		return []string{g.Route.Device}, true
	}
	if want.Direction != "incoming" || want.Device != "" || len(g.IncomingDevices) > 8 || !slices.Contains(g.IncomingDevices, g.Route.Device) {
		return nil, false
	}
	result := slices.Clone(g.IncomingDevices)
	slices.Sort(result)
	for i, d := range result {
		if d == "" || d == "*" || len(d) > 255 || i > 0 && result[i-1] == d {
			return nil, false
		}
	}
	return result, true
}

type approvedGoRoom struct {
	base         func() bool
	room         PreparedRoomPlan
	grant        GoBridgeRoomGrant
	deviceStore  trust.Store
	feed         *prepared.DevicePairFeed
	approved     map[string]trust.Result
	selectDevice func(string) bool
	ready        func() bool
	epoch        uint64
}

func (r *GoProfileRuntime) prepareRoom(task, lifetime context.Context, req rtcwire.Message) (approvedGoRoom, error) {
	var out approvedGoRoom
	if !r.Live() || task == nil || task.Err() != nil || lifetime == nil || lifetime.Err() != nil || !validCall(req) ||
		r.config.Profile.Pin().User != req.GhostMXID {
		return out, ErrGoProfileRuntime
	}
	wanted := requestRoute(req)
	grant, e := r.config.Authorize(task, wanted)
	if e != nil || !grant.matches(wanted) {
		return out, errors.Join(ErrGoProfileRuntime, e)
	}
	profile := r.config.Profile
	base := func() bool { return r.Live() && lifetime.Err() == nil && grant.Current() }
	if !base() {
		return out, ErrGoProfileRuntime
	}
	devices, ok := grant.deviceAudience(wanted)
	if !ok {
		return out, ErrGoProfileRuntime
	}
	devStore, e := deviceStoreForGrant(r.config.ValidatedDevices, wanted, grant, devices)
	if e != nil {
		return out, e
	}
	approved := make(map[string]trust.Result, len(devices))
	proofs := make([]admission.DeviceProof, 0, len(devices))
	for _, device := range devices {
		checked, e := profile.VerifyAndStoreRemote(task, devStore, wanted.User, device, base)
		if e != nil {
			return out, e
		}
		approved[device] = checked
		proofs = append(proofs, checked.Proof)
	}
	if req.Type == "outgoing" {
		enc := base64.RawStdEncoding
		d := approved[grant.Route.Device].Proof
		if req.ExpectedSigningKey != enc.EncodeToString(d.SigningKey[:]) ||
			req.ExpectedIdentityKey != enc.EncodeToString(d.IdentityKey[:]) {
			return out, ErrGoProfileRuntime
		}
	}
	// On direct calls confirm an exclusive joined room independently of
	// the RTC roster. Group eligibility is authorized by the host grant,
	// not inferred from the exact selectors below.
	if !wanted.Group {
		if e = profile.VerifyDirectAudience(task, wanted.Room, wanted.User, wanted.Bot, base); e != nil {
			return out, e
		}
	}
	var roomRoutes []func()
	releaseRoutes := func() {
		for _, done := range roomRoutes {
			done()
		}
	}
	readyToReturn := false
	defer func() {
		if !readyToReturn {
			releaseRoutes()
		}
	}()
	for _, proof := range proofs {
		done, e := r.routes.RegisterRoom(prepared.RoomKeyPermit{Sender: proof, Room: id.RoomID(wanted.Room), Current: base})
		if e != nil {
			return out, e
		}
		roomRoutes = append(roomRoutes, done)
	}
	stopRoute := context.AfterFunc(lifetime, releaseRoutes)
	defer func() {
		if !readyToReturn {
			stopRoute()
		}
	}()
	witness, e := r.inbox.AwaitWitness(task)
	if e != nil {
		return out, e
	}
	format, flow := membership.MSC, focus.MSC4195
	if req.MembershipFormat == "room_state" {
		format, flow = membership.RoomState, focus.LegacyOpenID
	}
	if format == membership.RoomState && r.config.LegacyLeave == nil {
		return out, ErrGoProfileRuntime
	}
	features, target, policy, e := profile.DiscoverRTC(task, flow, base)
	if e != nil {
		return out, e
	}
	if !features.StickyEvents || format == membership.MSC && !features.ModernMembership {
		return out, focus.ErrRTCCapabilities
	}
	if format == membership.RoomState && !features.DelayedEvents {
		return out, focus.ErrRTCCapabilities
	}
	epoch := r.generation.Add(1)
	if epoch == 0 {
		r.stop()
		return out, ErrGoProfileRuntime
	}
	type selectedPeer struct{ device string }
	var selected atomic.Pointer[selectedPeer]
	guards := make(map[string]func() bool, len(approved))
	for device, p := range approved {
		guards[device] = r.watchPeer(lifetime, wanted, devStore, p, base)
	}
	pinSelected := func(device string) bool {
		g, ok := guards[device]
		if !ok || !g() {
			return false
		}
		chosen := &selectedPeer{device}
		if selected.CompareAndSwap(nil, chosen) {
			return true
		}
		return selected.Load().device == device
	}
	watch := func() bool {
		if !base() || !witness() {
			return false
		}
		if exact := selected.Load(); exact != nil {
			return guards[exact.device]()
		}
		for _, guard := range guards {
			if !guard() {
				return false
			}
		}
		return true
	}
	var approvedIncoming []string
	if req.Type == "incoming" {
		approvedIncoming = devices
	}
	feed, e := profile.OpenPairFeed(task, lifetime, prepared.DevicePairFeedPlan{Config: admission.Config{
		Room: wanted.Room, Slot: wanted.Slot, ControllerUser: wanted.Ghost, ControllerDevice: profile.Pin().Device,
		RemoteUser: wanted.User, RemoteDevice: req.ExpectedDevice, ApprovedIncomingDevices: approvedIncoming, FeedEpoch: epoch, Format: format, Incoming: req.Type == "incoming",
	}, State: r.config.State, StableSync: r.config.StableSync, Witness: watch})
	if e != nil {
		return out, e
	}
	ready := func() bool { return watch() && feed.Live() }
	owned := ready
	var handover *groupHandoverFence
	if wanted.Group {
		handover = newGroupHandoverFence(watch, ready)
		owned = handover.ownsController
	}
	cleanup := func() bool { return r.Live() && grant.CleanupCurrent() }
	member := prepared.OwnedMembershipPlan{Format: format, Room: wanted.Room, Slot: wanted.Slot, Target: target, State: r.config.State,
		Video: req.Video, StableMemberType: features.StableMemberType, LegacyJournal: r.config.LegacyLeave,
		LegacyDelayedLeave: 30 * time.Second, Current: owned, CleanupCurrent: cleanup,
		CanAlert: func(target string) bool { return req.Type == "incoming" && target == wanted.User && ready() },
		RoomRecipients: prepared.RoomRecipients{Room: id.RoomID(wanted.Room), Approved: proofs,
			Current: ready, CleanupCurrent: cleanup}}
	readyToReturn = true
	return approvedGoRoom{base: base, room: PreparedRoomPlan{Profile: profile, Membership: member, Policy: policy, Features: features.Features, handover: handover},
		grant: grant, deviceStore: devStore, feed: feed, approved: approved, selectDevice: pinSelected, ready: ready, epoch: epoch}, nil
}

// watchPeer uses the incumbent 30s/5s verification window. Missing or
// changed records close the current lease; it is never reseeded in place.
func (r *GoProfileRuntime) watchPeer(lifetime context.Context, route BridgeRoomRoute, store trust.Store, seen trust.Result, base func() bool) func() bool {
	var expiry atomic.Pointer[time.Time]
	set := func() {
		end := time.Now().Add(35 * time.Second)
		expiry.Store(&end)
	}
	set()
	go func() {
		tick := time.NewTicker(30 * time.Second)
		defer tick.Stop()
		defer expiry.Store(nil)
		for base() {
			select {
			case <-lifetime.Done():
				return
			case <-r.ctx.Done():
				return
			case <-tick.C:
			}
			task, stop := context.WithTimeout(lifetime, 5*time.Second)
			current, e := trust.Refresh(task, r.config.Profile, store, seen.Proof.User, seen.Proof.Device)
			if e == nil && seen.Same(current) && !route.Group {
				e = r.config.Profile.VerifyDirectAudience(task, route.Room, route.User, route.Bot, base)
			}
			live := base() && task.Err() == nil
			stop()
			last := expiry.Load()
			if e != nil || !seen.Same(current) || !live || last == nil || !time.Now().Before(*last) {
				return
			}
			set()
		}
	}()
	return func() bool { until := expiry.Load(); return until != nil && time.Now().Before(*until) && base() }
}

func (r *GoProfileRuntime) prepareVideo(ctx context.Context) error {
	if !r.Live() || ctx.Err() != nil {
		return ErrGoProfileRuntime
	}
	if r.videoVerified.Load() {
		return nil
	}
	binary := r.config.FFmpeg
	if binary == "" {
		binary = "ffmpeg"
	}
	probe, stop := context.WithTimeout(ctx, 8*time.Second)
	defer stop()
	cmd := exec.CommandContext(probe, binary, "-v", "error", "-nostdin", "-f", "lavfi", "-i", "color=c=black:s=16x16:r=1", "-frames:v", "1",
		"-an", "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency", "-f", "h264", "pipe:1")
	if e := cmd.Run(); e != nil || !r.Live() || probe.Err() != nil {
		return ErrVideoGeneration
	}
	r.videoVerified.Store(true)
	return nil
}

// OutgoingHooks supplies the actual profile, durable key inbox, fresh Matrix
// room admission and independently approved route to the existing worker.
func (r *GoProfileRuntime) makeGroupOperator(task context.Context, req rtcwire.Message, grant GoBridgeRoomGrant, room *JoinedGoRoom, keys AdmittedGoMedia) (*GroupWireOperator, error) {
	if !req.Group {
		return nil, nil
	}
	if !grant.matches(requestRoute(req)) {
		return nil, ErrIndependentGroupUnavailable
	}
	// An approved pair may carry the provider's aggregate even when
	// independent publication is off or the group has no bot owner.
	if r.config.GroupOperator == nil || req.BridgeBotMXID == "" || req.GhostMXID != req.BridgeBotMXID {
		return nil, nil
	}
	op, e := r.config.GroupOperator(task, req, grant, room, keys)
	if op == nil || e != nil {
		return nil, errors.Join(ErrIndependentGroupUnavailable, e)
	}
	return op, nil
}

func (r *GoProfileRuntime) OutgoingHooks() OutgoingHooks {
	return GoOutgoingCallHooks(func(task, lifetime context.Context, req rtcwire.Message) (GoOutgoingRoomPlan, error) {
		p, e := r.prepareRoom(task, lifetime, req)
		if e != nil {
			return GoOutgoingRoomPlan{}, e
		}
		var lookup func(context.Context, func() bool) error
		if req.Group {
			anchor := p.approved[req.ExpectedDevice]
			lookup = func(work context.Context, current func() bool) error {
				if !anchor.Proof.Confirmed || anchor.Proof.User != req.ExpectedUserMXID ||
					anchor.Proof.Device != req.ExpectedDevice || !current() {
					return errGroupInviteAuthority
				}
				if e := r.config.Profile.RefreshOwnIdentity(work, current); e != nil {
					return e
				}
				remote, e := trust.Refresh(work, r.config.Profile, p.deviceStore, anchor.Proof.User, anchor.Proof.Device)
				if e != nil || !anchor.Same(remote) || !current() {
					return errors.Join(errGroupInviteAuthority, e)
				}
				return nil
			}
		}
		var recoveryAudience func(context.Context, func() bool) error
		if req.Peer == "call-link" {
			recoveryAudience = func(work context.Context, current func() bool) error {
				return r.config.Profile.VerifyDirectAudience(work, req.RoomID, req.ExpectedUserMXID, req.BridgeBotMXID, current)
			}
		}
		return GoOutgoingRoomPlan{Setup: OutgoingSetup{Gate: p.feed.Gate(), DeviceQuery: r.config.Profile, ValidatedDevices: p.deviceStore,
			Replay: r.config.Replay, Current: p.ready, PrepareVideo: r.prepareVideo},
			Room: p.room, InviteLookup: lookup, recoveryAudience: recoveryAudience, Register: r.routes.RegisterMedia, Bitrate: r.config.Bitrate, FFmpeg: r.config.FFmpeg,
			GroupOperator: func(ctx context.Context, q rtcwire.Message, room *JoinedGoRoom, keys AdmittedGoMedia) (*GroupWireOperator, error) {
				return r.makeGroupOperator(ctx, q, p.grant, room, keys)
			}}, nil
	})
}
