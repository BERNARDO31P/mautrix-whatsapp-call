package connector

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/rtp"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2/database"
)

const (
	rtcOutgoingPeerAnswerBudget = 120 * time.Second
	rtcRelayReadyBudget         = 30 * time.Second
)

// dispatchIncomingToRTCGateway is opt-in. Until a real MatrixRTC worker is
// deployed at the configured private Unix socket, normal WhatsApp messaging
// continues and no call is answered by the bridge.
func (wa *WhatsAppClient) dispatchIncomingToRTCGateway(call *meowcaller.Call) {
	ctx, cancel := context.WithCancel(wa.Main.Bridge.BackgroundCtx)
	if !wa.tryRegisterIncomingRTCGateway(call.ID(), call, cancel) {
		cancel()
		return
	}

	go func() {
		defer cancel()
		if err := wa.runIncomingRTCGateway(ctx, call); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.EOF) {
			wa.UserLogin.Log.Warn().Err(err).Str("call_id", call.ID()).Msg("MatrixRTC gateway unavailable or disconnected; WhatsApp call not automatically answered")
		}
	}()
}

// Register under the same lock as teardownVoIP. A removed or replaced call
// must not recreate its gateway cancellation entry after the disconnect snapshot.
func (wa *WhatsAppClient) tryRegisterIncomingRTCGateway(callID string, call *meowcaller.Call, cancel context.CancelFunc) bool {
	wa.voipCallsMu.Lock()
	defer wa.voipCallsMu.Unlock()
	if callID == "" || call == nil || wa.voipCalls[callID] != call || call.State() == meowcaller.CallPhaseEnded {
		return false
	}
	if _, exists := wa.voipGatewayCancel[callID]; exists {
		return false
	}
	if wa.voipGatewayCancel == nil {
		wa.voipGatewayCancel = make(map[string]context.CancelFunc)
	}
	wa.voipGatewayCancel[callID] = cancel
	return true
}

// rtcRoomPeerJID follows Whatsmeow's hosted sender normalization for DM
// lookup and reflected-self detection only. Keep the original live address: its
// device/domain can still be significant to signaling and capability checks.
func rtcRoomPeerJID(peer types.JID) types.JID {
	peer = peer.ToNonAD()
	switch peer.Server {
	case types.HostedServer:
		peer.Server = types.DefaultUserServer
	case types.HostedLIDServer:
		peer.Server = types.HiddenUserServer
	}
	return peer
}

// Lookup is read-only; never create a portal just because an unknown caller
// reached the linked WhatsApp device. A matching existing Matrix room is
// mandatory before announcing a native MatrixRTC call to the worker.
func (wa *WhatsAppClient) rtcRoomForPeer(ctx context.Context, peer types.JID) (string, string, string, error) {
	peer = rtcRoomPeerJID(peer)
	if peer.IsEmpty() || peer.User == "" {
		return "", "", "", errors.New("missing WhatsApp peer")
	}
	// Prefer the canonical LID portal, but retain the original PN even
	// if a reverse alias lookup is temporarily unavailable.
	candidates := wa.matrixRTCCallCandidateJIDs(ctx, peer)
	for i, candidate := range candidates {
		if candidate.Server == types.HiddenUserServer {
			candidates[0], candidates[i] = candidates[i], candidates[0]
			break
		}
	}
	for _, jid := range candidates {
		portal, err := wa.Main.Bridge.DB.Portal.GetByKey(ctx, wa.makeWAPortalKey(jid))
		if err != nil {
			return "", "", "", fmt.Errorf("portal lookup for %s: %w", jid, err)
		}
		if portal != nil && portal.MXID != "" && portal.RoomType == database.RoomTypeDM {
			if portal.OtherUserID == "" {
				return "", "", "", fmt.Errorf("DM portal %s has no WhatsApp ghost identity", portal.MXID)
			}
			if !rtcPortalLoginMatches(string(wa.UserLogin.ID), string(portal.Receiver), false) {
				return "", "", "", errors.New("existing DM portal belongs to another WhatsApp login")
			}
			if wa.UserLogin.UserMXID == "" {
				return "", "", "", errors.New("WhatsApp login has no Matrix user identity")
			}
			return string(portal.MXID), wa.Main.Bridge.Matrix.FormatGhostMXID(portal.OtherUserID).String(), wa.UserLogin.UserMXID.String(), nil
		}
	}
	return "", "", "", fmt.Errorf("no existing Matrix room for WhatsApp peer %s", peer)
}

func (wa *WhatsAppClient) rtcRoomForCall(ctx context.Context, call *meowcaller.Call) (roomID, rtcMXID, expectedMXID, peer string, group bool, groupJID string, err error) {
	if call == nil {
		return "", "", "", "", false, "", errors.New("missing WhatsApp call")
	}
	if state, ok := call.GroupState(); ok {
		if state.GroupJID.IsEmpty() {
			return "", "", "", "", true, "", errors.New("WhatsApp group call has no group JID")
		}
		jid := state.GroupJID.ToNonAD()
		portal, lookupErr := wa.Main.Bridge.DB.Portal.GetByKey(ctx, wa.makeWAPortalKey(jid))
		if lookupErr != nil {
			return "", "", "", "", true, jid.String(), fmt.Errorf("group portal lookup for %s: %w", jid, lookupErr)
		}
		if portal == nil || portal.MXID == "" || portal.RoomType != database.RoomTypeDefault {
			return "", "", "", "", true, jid.String(), fmt.Errorf("no existing Matrix room for WhatsApp group %s", jid)
		}
		if !rtcPortalLoginMatches(string(wa.UserLogin.ID), string(portal.Receiver), true) {
			return "", "", "", "", true, jid.String(), errors.New("existing group portal belongs to another WhatsApp login")
		}
		if wa.UserLogin.UserMXID == "" {
			return "", "", "", "", true, jid.String(), errors.New("WhatsApp login has no Matrix user identity")
		}
		// A shared group portal can exist for a different linked account.
		// Require an existing association before ringing the Matrix user.
		if portal.Receiver == "" {
			association, assocErr := wa.Main.Bridge.DB.UserPortal.Get(ctx, wa.UserLogin.UserLogin, portal.PortalKey)
			if assocErr != nil {
				return "", "", "", "", true, jid.String(), fmt.Errorf("group portal login lookup: %w", assocErr)
			}
			if association == nil {
				return "", "", "", "", true, jid.String(), errors.New("WhatsApp login is not associated with the existing group portal")
			}
		}
		return string(portal.MXID), wa.Main.Bridge.Bot.GetMXID().String(), wa.UserLogin.UserMXID.String(), jid.String(), true, jid.String(), nil
	}
	roomID, rtcMXID, expectedMXID, err = wa.rtcRoomForPeer(ctx, call.Peer())
	if err != nil {
		return "", "", "", "", false, "", err
	}
	return roomID, rtcMXID, expectedMXID, call.Peer().ToNonAD().String(), false, "", nil
}

func installRTCMediaCallbacks(ctx context.Context, call *meowcaller.Call, wire *rtcwire.Peer, wireCallID string, stop context.CancelFunc, camera *directCameraCutover) {
	enqueue := routeRTCMediaCallbacks(ctx, stop, wireCallID, func(u rtcMediaCallback) error {
		if u.upgrade != 0 {
			if err := call.AutoAcceptVideo(ctx, u.upgrade); err != nil && !errors.Is(err, meowcaller.ErrVideoDecisionMode) {
				if errors.Is(err, meowcaller.ErrNoPendingVideoUpgrade) {
					// Ordered callbacks can outlive a withdrawn or accepted request.
					return nil
				}
				return err
			}
		}
		if err := wire.SendContext(ctx, u.msg); err != nil {
			return err
		}
		camera.startWritten(u.cameraResume)
		return nil
	}, func(u rtcMediaCallback) error {
		return wire.SendContext(ctx, u.msg)
	})
	call.OnVideoKeyframeRequest(func() { enqueue(rtcMediaCallback{msg: rtcwire.Message{Type: "whatsapp_video_keyframe"}}) })
	subscribeVideo := call.OnVideoState
	if camera != nil {
		subscribeVideo = call.OnVideoStateWithCameraReplay
	}
	subscribeVideo(func(s meowcaller.VideoState) {
		var generation uint64
		if s.Upgrade {
			generation = s.UpgradeGeneration
		}
		enqueue(rtcMediaCallback{
			msg:          rtcwire.Message{Type: "whatsapp_video_state", State: s.Raw, Orientation: s.Orientation},
			upgrade:      generation,
			cameraResume: camera.stage(s.Raw),
		})
	})
	call.OnMuteState(func(muted bool) {
		kind := "whatsapp_audio_unmute"
		if muted {
			kind = "whatsapp_audio_mute"
		}
		enqueue(rtcMediaCallback{msg: rtcwire.Message{Type: kind, Muted: muted}})
	})
}

// outboundVideoRole belongs to one ordered gateway video worker. Generation
// zero remains the existing direct/aggregate wire mode.
type outboundVideoRole struct {
	blocked        bool
	screen         bool
	generation     uint64
	lastGeneration uint64
}

func (v *outboundVideoRole) acceptsFrame(generation uint64) bool {
	if v.blocked || (v.lastGeneration != 0 && v.generation == 0) {
		return false
	}
	return generation == v.generation
}

func (v *outboundVideoRole) apply(ctx context.Context, call *meowcaller.Call, event rtcwire.Message) error {
	screen := event.Type == "matrix_video_screen_start"
	starting := screen || event.Type == "matrix_video_start" || event.Type == "matrix_video_unmute"
	if starting && event.Generation != 0 {
		if !event.Group || !call.IsGroup() || event.Generation <= v.lastGeneration {
			return fmt.Errorf("invalid outbound video source generation")
		}
	} else if screen || starting && v.lastGeneration != 0 {
		return fmt.Errorf("missing outbound video source generation")
	}
	// A screen-share start requires an active video sender as well as a
	// committed group video mode.
	// Keep the existing primary sender alive during camera/display switches.
	if starting {
		if err := call.SetVideoEnabledContext(ctx, true); err != nil {
			return err
		}
		if screen && !call.IsVideoTransmitReady() {
			return fmt.Errorf("screen sharing requires negotiated group video")
		}
	}
	if v.screen != screen {
		// The provider uses a single primary video stream. Do not send
		// frames for the new role until its signalling is submitted.
		shareCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := call.SetScreenShareContext(shareCtx, screen, nil); err != nil {
			return err
		}
		v.screen = screen
	}
	if starting {
		v.blocked = false
		v.generation = event.Generation
		if event.Generation != 0 {
			v.lastGeneration = event.Generation
		}
	} else {
		v.generation = 0
	}
	return nil
}

func (wa *WhatsAppClient) startGatewayAudioControl(ctx context.Context, stop context.CancelFunc, call *meowcaller.Call, bus *voipbridge.MediaBus) *rtcProviderAudioControl {
	return startRTCProviderAudioControl(ctx, bus.SetAudioMuted, call.SetMutedContext, func(err error) {
		wa.UserLogin.Log.Warn().Err(err).Str("call_id", call.ID()).Msg("MatrixRTC audio control failed")
		stop()
	})
}

// An unnegotiated camera may be unavailable while the group's audio is
// healthy. Do not let pictures reopen the camera until a later valid start.
func (v *outboundVideoRole) declineUnavailable(err error) bool {
	if !errors.Is(err, meowcaller.ErrGroupVideoUnavailable) {
		return false
	}
	v.blocked = true
	v.generation = 0
	return true
}

func applyMatrixRTCVideoControl(ctx context.Context, call *meowcaller.Call, role *outboundVideoRole, event rtcwire.Message) error {
	switch event.Type {
	case "matrix_video_start", "matrix_video_unmute", "matrix_video_screen_start":
		return role.apply(ctx, call, event)
	case "matrix_video_stop", "matrix_video_mute":
		if err := role.apply(ctx, call, event); err != nil {
			return err
		}
		if event.Type == "matrix_video_mute" || call.IsGroup() {
			return call.SetVideoEnabledContext(ctx, false)
		}
		return call.StopVideoContext(ctx)
	default:
		return fmt.Errorf("unsupported MatrixRTC video control %q", event.Type)
	}
}

func queueMatrixRTCMediaControl(bus *voipbridge.MediaBus, video *rtcwire.VideoPump, audio *rtcProviderAudioControl, event rtcwire.Message) error {
	switch event.Type {
	case "matrix_video_resync":
		bus.RequestVideoResync()
		return nil
	case "matrix_video_start", "matrix_video_unmute", "matrix_video_screen_start", "matrix_video_stop", "matrix_video_mute":
		return video.Control(event)
	case "matrix_audio_mute", "matrix_audio_unmute":
		return audio.enqueue(event.Type == "matrix_audio_mute")
	default:
		return fmt.Errorf("unsupported MatrixRTC media control %q", event.Type)
	}
}

func (wa *WhatsAppClient) startGatewayVideoPump(ctx context.Context, stop context.CancelFunc, wire *rtcwire.Peer,
	callID string, call *meowcaller.Call,
) *rtcwire.VideoPump {
	var role outboundVideoRole
	var forwarding rtcwire.VideoForwardState
	return rtcwire.StartVideoPump(ctx, func(controlCtx context.Context, event rtcwire.Message) error {
		if err := applyMatrixRTCVideoControl(controlCtx, call, &role, event); err != nil {
			if role.declineUnavailable(err) {
				forwarding.Reset()
				wa.UserLogin.Log.Info().Str("call_id", call.ID()).Msg("WhatsApp group has not negotiated video; continuing audio")
				return nil
			}
			return err
		}
		forwarding.Control(event.Type)
		return nil
	}, func(event rtcwire.Message, gap bool, current func() bool) error {
		live := current()
		if gap || !live {
			forwarding.Discontinuity()
		}
		if !live || !role.acceptsFrame(event.Generation) {
			return nil
		}
		return forwardMatrixRTCVideo(ctx, wire, callID, call, &forwarding, event, current)
	}, func() error {
		return forwarding.RequestKeyframe(func() error {
			return wire.SendContext(ctx, rtcwire.Message{Type: "whatsapp_video_keyframe", CallID: callID})
		})
	}, func(err error) {
		wa.UserLogin.Log.Warn().Err(err).Str("call_id", call.ID()).Msg("MatrixRTC video worker failed")
		stop()
	})
}

// Element X currently uses MSC3401 room-state membership and legacy SFU
// authorization. A server supporting newer MSCs does not imply that the
// receiving client uses them. Explicitly opt into MSC for newer clients.
func incomingRTCMembershipFormat(value string) (string, error) {
	switch value {
	case "", "room_state":
		return "room_state", nil
	case "msc":
		return "msc", nil
	default:
		return "", errors.New("invalid MATRIXRTC_INCOMING_MEMBERSHIP_FORMAT (expected room_state or msc)")
	}
}

func (wa *WhatsAppClient) runIncomingRTCGateway(ctx context.Context, call *meowcaller.Call) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	// Terminal phase precedes media cleanup and OnEnd delivery. Close the
	// worker connection promptly even if cleanup or a callback is blocked.
	go monitorRTCPeerEnd(ctx, 100*time.Millisecond, func() bool {
		return call.State() == meowcaller.CallPhaseEnded
	}, stop)
	answered := false
	var pickupAttempt rtcPickupAttempt
	defer func() {
		pickupStarted := pickupAttempt.retire()
		if call.State() == meowcaller.CallPhaseEnded {
			return
		}
		if pickupStarted {
			// Pickup may have been submitted even if its response was lost.
			// Never retry an accept; retire the original call and settle its terminal signal.
			if err := call.Hangup(); err != nil {
				wa.UserLogin.Log.Warn().Err(err).Str("call_id", call.ID()).Msg("WhatsApp pickup terminal settlement unconfirmed")
			}
		} else {
			// A failed local gateway is not a user decision to decline.
			call.DismissUnanswered()
		}
	}()
	format, err := incomingRTCMembershipFormat(os.Getenv("MATRIXRTC_INCOMING_MEMBERSHIP_FORMAT"))
	if err != nil {
		return err
	}
	roomID, ghostMXID, expectedMXID, peer, group, groupJID, err := wa.rtcRoomForCall(ctx, call)
	if err != nil {
		return err
	}
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.DialContext(ctx, "unix", wa.Main.Config.RTCGatewaySocket)
	if err != nil {
		return fmt.Errorf("connect to private RTC worker: %w", err)
	}
	defer conn.Close()
	// Closing this connection interrupts a blocked Read on call end/disconnect.
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	wire := rtcwire.NewPeer(conn, conn)
	err = wire.SendContext(ctx, rtcwire.Message{
		Type: "incoming", LoginID: string(wa.UserLogin.ID),
		CallID: call.ID(), RoomID: roomID, SlotID: matrixRTCSlotDefault, MembershipFormat: format, GhostMXID: ghostMXID, BridgeBotMXID: wa.Main.Bridge.Bot.GetMXID().String(), ExpectedUserMXID: expectedMXID,
		Peer: peer, Group: group, GroupJID: groupJID, Video: call.IsVideo(),
	})
	if err != nil {
		return err
	}
	var cameraCutover *directCameraCutover
	if !group {
		cameraCutover = &directCameraCutover{}
	}
	installRTCMediaCallbacks(ctx, call, wire, call.ID(), stop, cameraCutover)
	// Do not hold an unattended incoming WhatsApp call indefinitely. The
	// worker must explicitly report user acceptance after RTC setup.
	_ = conn.SetReadDeadline(time.Now().Add(120 * time.Second))
	frames := rtcwire.StreamFrames(ctx, wire.Read)
	var audioScratch [rtcwire.AudioSamples]float32
	var videoPump *rtcwire.VideoPump
	var transition *gatewayParticipantTransition
	var audioControl *rtcProviderAudioControl
	for {
		var event rtcwire.Message
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-frames:
			if !ok {
				return io.EOF
			}
			event = msg
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		if event.CallID != call.ID() {
			return fmt.Errorf("call ID mismatch from RTC worker")
		}
		if event.Type == "answer" && !answered {
			bus, err := wa.attachVoIPMedia(call.ID(), call)
			if err != nil {
				return err
			}
			cameraCutover.attach(bus)
			_ = conn.SetReadDeadline(time.Time{})
			independentEligible := group && ghostMXID == wa.Main.Bridge.Bot.GetMXID().String()
			pickup, done := context.WithTimeout(ctx, 20*time.Second)
			pending, err := rtcwire.AwaitPickup(pickup, call.ID(), frames, independentEligible, func(attempt context.Context) error {
				if !pickupAttempt.begin() {
					return context.Canceled
				}
				wa.UserLogin.Log.Info().Str("call_id", call.ID()).Msg("MatrixRTC authorized WhatsApp pickup")
				return call.AnswerContext(attempt)
			})
			done()
			if err != nil {
				// Preserve an explicit decline when pickup was never
				// admitted. Once the provider answer began, its outcome is
				// ambiguous and the existing deferred hangup owns cleanup.
				if errors.Is(err, rtcwire.ErrPickupRejected) && pickupAttempt.claimUnansweredDecline() {
					return settleRTCProviderCall(stop, conn, call.Reject)
				}
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			answered = true
			audioControl = wa.startGatewayAudioControl(ctx, stop, call, bus)
			videoPump = wa.startGatewayVideoPump(ctx, stop, wire, call.ID(), call)
			wa.UserLogin.Log.Info().Str("call_id", call.ID()).Msg("MatrixRTC pickup submitted to WhatsApp")
			// Pickup acknowledgement is not proof of an operational media path.
			// Keep consuming worker controls while the bounded watchdog runs.
			if !group {
				go func() {
					if err := awaitRTCRelay(ctx, rtcRelayReadyBudget, 100*time.Millisecond, call.RelayReady, func() bool {
						return call.State() == meowcaller.CallPhaseEnded
					}); err != nil && ctx.Err() == nil {
						wa.UserLogin.Log.Warn().Err(err).Str("call_id", call.ID()).Msg("Incoming WhatsApp relay unavailable after pickup")
						stop()
					}
				}()
			}
			for _, control := range pending.Controls {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := queueMatrixRTCMediaControl(bus, videoPump, audioControl, control); err != nil {
					return err
				}
			}
			if pending.DroppedVideo {
				videoPump.RequestRefresh()
			}
			transition = wa.startGatewayParticipantTransition(ctx, stop, wire, call.ID(), bus, call, independentEligible)
			if pending.ParticipantRequest != nil {
				if err := transition.handle(*pending.ParticipantRequest); err != nil {
					return err
				}
			}
		} else if answered && (event.Type == "matrix_participant_request" || event.Type == "matrix_participant_ready" || event.Type == "matrix_participant_decline" || event.Type == "matrix_participant_keyframe") {
			if err := transition.handle(event); err != nil {
				return err
			}
		} else if event.Type == "reject" && !answered {
			return settleRTCProviderCall(stop, conn, call.Reject)
		} else if event.Type == "hangup" {
			if !answered {
				return fmt.Errorf("RTC worker ended before pickup")
			}
			return settleRTCProviderCall(stop, conn, call.Hangup)
		} else if event.Type == "matrix_audio" && answered {
			bus, found := wa.currentVoIPMedia(call.ID(), call)
			if !found {
				return io.EOF
			}
			if err := rtcwire.DecodePCMInto(audioScratch[:], event.Data); err != nil {
				return err
			}
			if err = bus.SendAudioToWhatsApp(audioScratch[:]); err != nil {
				return err
			}
		} else if event.Type == "matrix_video" && answered {
			videoPump.Frame(event)
		} else if answered && (strings.HasPrefix(event.Type, "matrix_video_") || strings.HasPrefix(event.Type, "matrix_audio_")) {
			bus, ok := wa.currentVoIPMedia(call.ID(), call)
			if !ok {
				return io.EOF
			}
			if err = queueMatrixRTCMediaControl(bus, videoPump, audioControl, event); err != nil {
				return err
			}
		} else if event.Type == "error" {
			return fmt.Errorf("RTC worker: %s", event.Reason)
		} else {
			return fmt.Errorf("unexpected RTC worker event %q in answered=%t state", event.Type, answered)
		}
	}
}

// rtcPickupAttempt arbitrates cleanup against the answer goroutine itself,
// not the receipt of a Matrix answer frame. A preflight failure never starts
// provider pickup; an admitted attempt remains ambiguous until settled.
type rtcPickupAttempt struct{ state atomic.Uint32 }

const (
	rtcPickupNotStarted uint32 = iota
	rtcPickupStarted
	rtcPickupRetired
)

func (p *rtcPickupAttempt) begin() bool {
	return p.state.CompareAndSwap(rtcPickupNotStarted, rtcPickupStarted)
}

func (p *rtcPickupAttempt) retire() bool {
	return p.state.Swap(rtcPickupRetired) == rtcPickupStarted
}

func (p *rtcPickupAttempt) claimUnansweredDecline() bool {
	return p.state.CompareAndSwap(rtcPickupNotStarted, rtcPickupRetired)
}

// settleRTCProviderCall fences local media and lets the worker start its
// independent Matrix leave before a potentially slow WhatsApp terminal send.
// A local socket close does not claim that either remote side has settled.
func settleRTCProviderCall(stop context.CancelFunc, worker io.Closer, settle func() error) error {
	stop()
	_ = worker.Close()
	return settle()
}

func formatWhatsAppEndReason(raw string) string {
	defaultReason := "WhatsApp peer rejected or ended the call"
	if raw == "" {
		return defaultReason
	}
	if code, found := strings.CutPrefix(raw, "server:"); found && code != "" {
		return fmt.Sprintf("WhatsApp rejected this destination (server %s)", code)
	}
	switch raw {
	case "reject", "remote-rejected":
		return "WhatsApp peer rejected the call"
	case "remote-hangup", "hangup":
		return "WhatsApp peer ended the call"
	case "media_failed":
		return "WhatsApp relay media setup failed"
	case "whatsapp-disconnect":
		return "WhatsApp disconnected while placing the call"
	case "whatsapp-ended":
		return defaultReason
	default:
		return fmt.Sprintf("WhatsApp call ended: %s", raw)
	}
}

// Ring lifetime cancels unanswered calls, not active calls. stop always cancels
// on explicit decline, bridge shutdown or normal hangup. accept disarms only
// the ring timer; it does NOT detach the bridge's parent cancellation.
var errRTCRelayEnded = errors.New("WhatsApp call ended before relay readiness")

// Await transport readiness without treating remote acceptance as media success.
func awaitRTCRelay(ctx context.Context, timeout, interval time.Duration, ready, ended func() bool) error {
	return awaitRTCRelayWithReader(ctx, timeout, interval, ready, ended, nil)
}

// The optional reader detects worker termination or an invalid early answer
// during the outgoing relay gate. A nil reader disables that select case.
func awaitRTCRelayWithReader(ctx context.Context, timeout, interval time.Duration, ready, ended func() bool, reading <-chan error) error {
	parent := ctx
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return rtcRelayGateCancellation(parent, err, ended, reading)
		}
		if err := checkRTCEarlyAnswer(reading); err != nil {
			return err
		}
		if ended() {
			return errRTCRelayEnded
		}
		if ready() {
			// Readiness may race terminal state or cancellation while the
			// transport callback is running. Prefer termination at the gate.
			if err := ctx.Err(); err != nil {
				return rtcRelayGateCancellation(parent, err, ended, reading)
			}
			if err := checkRTCEarlyAnswer(reading); err != nil {
				return err
			}
			if ended() {
				return errRTCRelayEnded
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return rtcRelayGateCancellation(parent, ctx.Err(), ended, reading)
		case err := <-reading:
			if err != nil {
				return err
			}
			return errors.New("unexpected Matrix answer before WhatsApp acceptance notification")
		case <-ticker.C:
		}
	}
}

// Preserve authoritative worker and peer outcomes when the local readiness
// deadline expires concurrently. Parent cancellation still takes precedence.
func rtcRelayGateCancellation(parent context.Context, gateErr error, ended func() bool, reading <-chan error) error {
	workerErr := checkRTCEarlyAnswer(reading)
	if err := parent.Err(); err != nil {
		return errors.Join(err, workerErr)
	}
	if workerErr != nil {
		return workerErr
	}
	if ended() {
		return errRTCRelayEnded
	}
	return gateErr
}

// Check before deciding a pre-answer terminal outcome, since the worker may
// have revoked admission concurrently with the ring or peer deadline.
func checkRTCPreAnswer(ctx context.Context, reading <-chan error) error {
	return errors.Join(ctx.Err(), checkRTCEarlyAnswer(reading))
}

// An already queued reader result predates the acceptance notification. A
// successful answer at this point is a protocol error, not media readiness.
func checkRTCEarlyAnswer(reading <-chan error) error {
	select {
	case err := <-reading:
		if err != nil {
			return err
		}
		return errors.New("unexpected Matrix answer before WhatsApp acceptance notification")
	default:
		return nil
	}
}

// Wait for the worker answer without losing a concurrently queued failure.
// A successful answer does not override cancellation of the call lifetime.
func awaitRTCMatrixAnswer(ctx context.Context, reading <-chan error) error {
	select {
	case err, ok := <-reading:
		if !ok {
			err = io.EOF
		}
		return errors.Join(ctx.Err(), err)
	case <-ctx.Done():
		select {
		case err, ok := <-reading:
			if !ok {
				err = io.EOF
			}
			return errors.Join(ctx.Err(), err)
		default:
			return ctx.Err()
		}
	}
}

// Keep monitoring WhatsApp after pickup, including while Matrix is still
// joining the SFU. Cancellation closes the gateway socket without waiting for
// a potentially blocked control-frame write.
func monitorRTCPeerEnd(ctx context.Context, interval time.Duration, ended func() bool, stop context.CancelFunc) {
	if ctx.Err() != nil {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if ended() {
			stop()
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Expired invitations and locally rejected frames must not disable later
// follow-ups. A transport failure, however, must reach the gateway owner.
func forwardRTCGroupUpdates(ctx context.Context, updates <-chan rtcGroupUpdate, send func([]string) error, rejected func(error)) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case update, ok := <-updates:
			if !ok {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if !time.Now().Before(update.deadline) {
				continue
			}
			if err := send(update.targets); err != nil {
				if rtcwire.IsLocalFrameError(err) {
					rejected(err)
					continue
				}
				return err
			}
		}
	}
}

func (wa *WhatsAppClient) runOutgoingRTCGateway(ctx context.Context, sessionID, roomID, slotID, membershipFormat, ghostMXID, expectedMXID, expectedDevice, expectedSigningKey, expectedIdentityKey, memberEvent, memberJoinID string, memberJoinTS uint64, peer string, group bool, groupJID string, intent string, ringDeadline time.Time, targets []string, groupUpdates <-chan rtcGroupUpdate, adHoc bool, linkToken string) error {
	parent := ctx
	matrixConnected := false
	defer func() {
		if group || matrixConnected || parent.Err() != nil {
			return
		}
		notify, cancel := context.WithTimeout(wa.Main.Bridge.BackgroundCtx, 8*time.Second)
		defer cancel()
		ghostID, ok := wa.Main.Bridge.Matrix.ParseGhostMXID(id.UserID(ghostMXID))
		if !ok {
			return
		}
		ghost, err := wa.Main.Bridge.GetGhostByID(notify, ghostID)
		if err != nil || ghost == nil {
			return
		}
		tx := fmt.Sprintf("wa-rtc-terminal-%x", sha256.Sum256([]byte(roomID+"\x00"+sessionID)))
		for attempt := 0; attempt < 2; attempt++ {
			_, err = ghost.Intent.SendMessage(notify, id.RoomID(roomID), rtcEventType(rtcDeclineStable, event.MessageEventType), &event.Content{Raw: map[string]any{"m.relates_to": map[string]any{"rel_type": "m.reference", "event_id": sessionID}}}, &bridgev2.MatrixSendExtra{TransactionID: tx})
			if err == nil {
				break
			}
		}
		if err != nil {
			wa.UserLogin.Log.Warn().Err(err).Msg("Failed to send terminal MatrixRTC decline")
		}
	}()
	ctx, stop, ringAccepted := newRTCRingLifetime(ctx, ringDeadline)
	defer stop()
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.DialContext(ctx, "unix", wa.Main.Config.RTCGatewaySocket)
	if err != nil {
		return fmt.Errorf("connect to private RTC worker: %w", err)
	}
	defer conn.Close()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	wire := rtcwire.NewPeer(conn, conn)
	if err = wire.SendContext(ctx, rtcwire.Message{
		Type: "outgoing", LoginID: string(wa.UserLogin.ID), CallID: sessionID,
		RoomID: roomID, SlotID: slotID, MembershipFormat: membershipFormat, ExpectedDevice: expectedDevice, ExpectedSigningKey: expectedSigningKey, ExpectedIdentityKey: expectedIdentityKey, MemberEvent: memberEvent, MemberJoinID: memberJoinID, MemberJoinTS: memberJoinTS, GhostMXID: ghostMXID, BridgeBotMXID: wa.Main.Bridge.Bot.GetMXID().String(), ExpectedUserMXID: expectedMXID, Peer: peer, Group: group && linkToken == "", GroupJID: groupJID, Intent: intent,
	}); err != nil {
		return err
	}

	_ = conn.SetReadDeadline(ringDeadline)
	ready, err := wire.Read()
	if err != nil {
		return err
	}
	if ready.CallID != sessionID {
		return fmt.Errorf("call ID mismatch from RTC worker")
	}
	if ready.Type == "error" || ready.Type == "reject" {
		return fmt.Errorf("RTC worker: %s", ready.Reason)
	}
	if ready.Type != "dial" {
		return fmt.Errorf("unexpected RTC worker event %q before WhatsApp dial", ready.Type)
	}
	// Require the worker to acknowledge the resolved mode before any WhatsApp dial.
	if (ready.Intent != "audio" && ready.Intent != "video") || ready.Video != (ready.Intent == "video") {
		return fmt.Errorf("RTC worker did not resolve outgoing media intent")
	}
	video := ready.Video
	_ = conn.SetReadDeadline(time.Time{})

	reading := make(chan error, 1)
	go func() {
		// Listen before starting the dial. Revoked admission cancels capability
		// discovery or an in-flight WhatsApp offer even before remote pickup.
		event, err := wire.Read()
		if err == nil && event.Type == "answer" && event.CallID == sessionID {
			reading <- nil
			return
		}
		if err == nil {
			err = fmt.Errorf("worker ended admission: %s", event.Reason)
		}
		reading <- err
		stop()
	}()
	var call *meowcaller.Call
	var bus *voipbridge.MediaBus
	if linkToken != "" {
		if ready.Intent != intent {
			return errors.New("RTC worker call-link intent mismatch")
		}
		call, bus, err = wa.startVoIPCallLink(ctx, linkToken, video)
	} else if group && adHoc {
		call, bus, err = wa.startVoIPAdHocGroupCall(ctx, groupJID, video, targets)
	} else if group {
		call, bus, err = wa.StartVoIPGroupCall(ctx, groupJID, video, targets...)
	} else {
		call, bus, err = wa.StartVoIPCall(ctx, peer, video)
	}
	if err != nil {
		if ctx.Err() != nil {
			return errors.Join(err, ctx.Err(), checkRTCEarlyAnswer(reading))
		}
		if sendErr := wire.SendContext(ctx, rtcwire.Message{Type: "reject", CallID: sessionID, Reason: func() string {
			if linkToken != "" {
				return "WhatsApp call-link outcome unavailable"
			}
			return err.Error()
		}()}); sendErr != nil {
			return errors.Join(err, sendErr)
		}
		return err
	}
	defer func() {
		if call.State() != meowcaller.CallPhaseEnded {
			if err := settleRTCProviderCall(stop, conn, call.Hangup); err != nil {
				wa.UserLogin.Log.Warn().Err(err).Str("call_id", call.ID()).Msg("Outgoing WhatsApp terminal settlement unconfirmed")
			}
		}
	}()
	if linkToken != "" && !wa.bindRTCLinkCall(roomID, slotID, sessionID, call) {
		return errors.New("call-link room session no longer current")
	}
	var cameraCutover *directCameraCutover
	if !group && linkToken == "" {
		cameraCutover = &directCameraCutover{}
		cameraCutover.attach(bus)
	}
	installRTCMediaCallbacks(ctx, call, wire, sessionID, stop, cameraCutover)

	accepted := make(chan struct{}, 1)
	markAccepted := func() {
		if ctx.Err() != nil || call.State() == meowcaller.CallPhaseEnded {
			return
		}
		ringAccepted()
		select {
		case accepted <- struct{}{}:
		default:
		}
	}
	if linkToken == "" {
		call.OnPeerAccept(markAccepted)
	}
	if group && linkToken == "" {
		call.OnReady(markAccepted)
	}
	recordedPickup := func() bool {
		if linkToken != "" {
			return call.IsCallLinkAdmitted()
		}
		return call.PeerAccepted() || (group && call.GroupPeerReadyForPickup())
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	acceptTimer := time.NewTimer(rtcOutgoingPeerAnswerBudget)
	defer acceptTimer.Stop()
	waiting := true
	for waiting {
		select {
		case <-ctx.Done():
			// Admission revocation queues the worker error before cancellation.
			// Preserve it even when the cancellation case wins the select.
			return checkRTCPreAnswer(ctx, reading)
		case err := <-reading:
			if err == nil {
				return fmt.Errorf("unexpected early Matrix answer")
			}
			return err
		case <-accepted:
			waiting = false
		case <-ticker.C:
			if err := checkRTCPreAnswer(ctx, reading); err != nil {
				return err
			}
			if call.State() == meowcaller.CallPhaseEnded {
				return wire.SendContext(ctx, rtcwire.Message{Type: "reject", CallID: sessionID, Reason: formatWhatsAppEndReason(call.TerminalReason())})
			}
			// Acceptance is recorded before its callback is delivered. Recover
			// promptly from a delayed callback. An exact provider group
			// roster can also settle pickup without waiting for speech.
			if recordedPickup() {
				markAccepted()
			}
		case <-acceptTimer.C:
			if err := checkRTCPreAnswer(ctx, reading); err != nil {
				return err
			}
			// The acceptance callback may have queued its notification at the
			// same instant as the timeout. Prefer a queued acceptance; the
			// checks below still reject canceled or terminal calls.
			select {
			case <-accepted:
				waiting = false
				continue
			default:
			}
			// Preserve a terminal outcome instead of misreporting it as
			// a no-answer timeout when both become observable together.
			if call.State() == meowcaller.CallPhaseEnded {
				return wire.SendContext(ctx, rtcwire.Message{Type: "reject", CallID: sessionID, Reason: formatWhatsAppEndReason(call.TerminalReason())})
			}
			// Recheck the same recorded admission conditions as polling.
			// A call-link admission can race the timer just like direct pickup.
			if recordedPickup() {
				waiting = false
				continue
			}
			if err := wire.SendContext(ctx, rtcwire.Message{Type: "reject", CallID: sessionID, Reason: "WhatsApp call was not answered before timeout"}); err != nil {
				return errors.Join(errors.New("WhatsApp call was not answered before timeout"), err)
			}
			return fmt.Errorf("WhatsApp call was not answered before timeout")
		}
	}

	// The pickup polling and answer deadline are no longer needed.
	ticker.Stop()
	acceptTimer.Stop()

	if err := checkRTCPreAnswer(ctx, reading); err != nil {
		return err
	}
	if call.State() == meowcaller.CallPhaseEnded || (linkToken != "" && !call.IsCallLinkAdmitted()) {
		return wire.SendContext(ctx, rtcwire.Message{Type: "reject", CallID: sessionID, Reason: formatWhatsAppEndReason(call.TerminalReason())})
	}
	ringAccepted() // Do not cancel an accepted call when the ring expires.
	// Direct calls must not join the ghost to MatrixRTC merely because the
	// remote phone accepted. The relay can still be silent or reject allocation.
	// Keep the existing group and call-link admission paths unchanged.
	if !group && linkToken == "" {
		gateErr := awaitRTCRelayWithReader(ctx, rtcRelayReadyBudget, 100*time.Millisecond, call.RelayReady, func() bool {
			return call.State() == meowcaller.CallPhaseEnded
		}, reading)
		if gateErr != nil {
			if ctx.Err() != nil {
				return errors.Join(gateErr, ctx.Err())
			}
			if errors.Is(gateErr, errRTCRelayEnded) {
				return wire.SendContext(ctx, rtcwire.Message{Type: "reject", CallID: sessionID, Reason: formatWhatsAppEndReason(call.TerminalReason())})
			}
			if errors.Is(gateErr, context.DeadlineExceeded) {
				timeoutErr := errors.New("WhatsApp relay media setup timed out")
				if err := wire.SendContext(ctx, rtcwire.Message{Type: "reject", CallID: sessionID, Reason: timeoutErr.Error()}); err != nil {
					return errors.Join(timeoutErr, err)
				}
				return timeoutErr
			}
			return gateErr
		}
		wa.UserLogin.Log.Info().Str("call_id", call.ID()).Msg("WhatsApp relay transport ready; forwarding peer acceptance")
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(err, checkRTCEarlyAnswer(reading))
	}
	if call.State() == meowcaller.CallPhaseEnded {
		return wire.SendContext(ctx, rtcwire.Message{Type: "reject", CallID: sessionID, Reason: formatWhatsAppEndReason(call.TerminalReason())})
	}
	// The worker must not have answered before we announced peer acceptance.
	// Check the queued reader result again at the readiness boundary, including
	// when the relay became ready without entering the waiting loop.
	if err = checkRTCEarlyAnswer(reading); err != nil {
		return err
	}
	go monitorRTCPeerEnd(ctx, 100*time.Millisecond, func() bool {
		return call.State() == meowcaller.CallPhaseEnded
	}, stop)
	if err = wire.SendContext(ctx, rtcwire.Message{Type: "whatsapp_answered", CallID: sessionID}); err != nil {
		return err
	}
	wa.UserLogin.Log.Info().Str("call_id", call.ID()).Msg("WhatsApp acceptance forwarded to MatrixRTC worker")
	_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	if err := awaitRTCMatrixAnswer(ctx, reading); err != nil {
		return err
	}
	// A queued answer can race cancellation or remote termination. Do not
	// advertise an established bridge or suppress the terminal notification
	// when the call has already ended.
	if err := ctx.Err(); err != nil {
		return err
	}
	if call.State() == meowcaller.CallPhaseEnded {
		return errors.New("WhatsApp call ended during MatrixRTC media join")
	}
	matrixConnected = true
	audioControl := wa.startGatewayAudioControl(ctx, stop, call, bus)
	_ = conn.SetReadDeadline(time.Time{})
	transition := wa.startGatewayParticipantTransition(ctx, stop, wire, sessionID, bus, call, group && linkToken == "" && ghostMXID == wa.Main.Bridge.Bot.GetMXID().String())

	var providerInvites chan rtcProviderInvite
	if group && !adHoc && linkToken == "" {
		providerInvites = make(chan rtcProviderInvite, rtcProviderInviteQueueDepth)
		go runRTCProviderInvites(ctx, providerInvites, func(attempt context.Context, targets []string) error {
			return wa.voipClient.InviteGroupMembers(attempt, call, targets)
		}, func(err error) {
			wa.UserLogin.Log.Warn().Err(err).Msg("Group participant invitation failed")
		})
		go func() {
			err := forwardRTCGroupUpdates(ctx, groupUpdates, func(targets []string) error {
				return wire.SendContext(ctx, rtcwire.Message{Type: "group_check", CallID: sessionID, Targets: targets})
			}, func(err error) {
				wa.UserLogin.Log.Warn().Err(err).Msg("Rejected local MatrixRTC group follow-up frame")
			})
			if err != nil && ctx.Err() == nil {
				wa.UserLogin.Log.Warn().Err(err).Msg("MatrixRTC group follow-up transport failed")
				stop()
			}
		}()
	}
	var audioScratch [rtcwire.AudioSamples]float32
	videoPump := wa.startGatewayVideoPump(ctx, stop, wire, sessionID, call)
	for {
		event, readErr := wire.Read()
		if readErr != nil {
			if ctx.Err() != nil {
				return nil
			}
			return readErr
		}
		// A read may return a buffered frame after cancellation. Do not
		// begin processing new controls or media for the retired session.
		if ctx.Err() != nil {
			return nil
		}
		if event.CallID != sessionID {
			return fmt.Errorf("call ID mismatch from RTC worker")
		}
		switch event.Type {
		case "matrix_participant_request", "matrix_participant_ready", "matrix_participant_decline", "matrix_participant_keyframe":
			if err := transition.handle(event); err != nil {
				return err
			}
		case "matrix_audio":
			if decodeErr := rtcwire.DecodePCMInto(audioScratch[:], event.Data); decodeErr != nil {
				return decodeErr
			}
			if err = bus.SendAudioToWhatsApp(audioScratch[:]); err != nil {
				return err
			}
		case "matrix_group_invite":
			if providerInvites == nil {
				return fmt.Errorf("RTC worker requested a group invitation outside a chat-bound group call")
			}
			if err := enqueueRTCProviderInvite(ctx, providerInvites, event.Targets); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				wa.UserLogin.Log.Warn().Err(err).Msg("Group participant invitation rejected locally")
			}
		case "matrix_video":
			videoPump.Frame(event)
		case "matrix_video_resync", "matrix_video_start", "matrix_video_screen_start", "matrix_video_stop", "matrix_video_mute", "matrix_video_unmute", "matrix_audio_mute", "matrix_audio_unmute":
			bus, ok := wa.currentVoIPMedia(call.ID(), call)
			if !ok {
				return io.EOF
			}
			if err = queueMatrixRTCMediaControl(bus, videoPump, audioControl, event); err != nil {
				return err
			}
		case "hangup", "reject":
			return settleRTCProviderCall(stop, conn, call.Hangup)
		case "error":
			return fmt.Errorf("RTC worker: %s", event.Reason)
		default:
			return fmt.Errorf("unexpected RTC worker event %q in outgoing call", event.Type)
		}
	}
}

// forwardMatrixRTCVideo is owned by one video worker per gateway. Recheck
// authority after a potentially blocking provider orientation update. Frames
// already submitted to the provider cannot be recalled.
func forwardMatrixRTCVideo(ctx context.Context, wire *rtcwire.Peer, callID string, call *meowcaller.Call, state *rtcwire.VideoForwardState, event rtcwire.Message, current func() bool) error {
	return state.Forward(call.IsVideoTransmitReady(), rtp.AUHasIDR(event.Data), event.Orientation, func() error {
		sent, err := wire.SendContextIfCurrent(ctx, rtcwire.Message{Type: "whatsapp_video_keyframe", CallID: callID}, current)
		if err == nil && !sent {
			return rtcwire.ErrVideoKeyframeRequestSkipped
		}
		return err
	}, func(orientation int) error {
		if !current() {
			return rtcwire.ErrVideoFrameDropped
		}
		controlCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		err := call.SetVideoOrientationContext(controlCtx, orientation)
		if errors.Is(err, meowcaller.ErrVideoFrameDropped) {
			return rtcwire.ErrVideoFrameDropped
		}
		return err
	}, func() error {
		if !current() {
			// No picture reached the provider. A queued role change will
			// reset orientation, but elapsed media age alone must not.
			return rtcwire.ErrVideoFrameExpired
		}
		err := call.SendOrientedVideoIfCurrent(event.Data, time.Duration(event.DurationUS)*time.Microsecond, event.Orientation, current)
		if errors.Is(err, meowcaller.ErrVideoFrameDropped) {
			return rtcwire.ErrVideoFrameDropped
		}
		return err
	})
}

func (wa *WhatsAppClient) currentVoIPMedia(callID string, expected *meowcaller.Call) (bus *voipbridge.MediaBus, found bool) {
	wa.voipCallsMu.RLock()
	defer wa.voipCallsMu.RUnlock()
	if expected == nil || wa.voipCalls[callID] != expected || expected.State() == meowcaller.CallPhaseEnded {
		return nil, false
	}
	bus = wa.voipMedia[callID]
	return bus, bus != nil
}

func (wa *WhatsAppClient) pumpWhatsAppAudio(ctx context.Context, stop context.CancelFunc, wire *rtcwire.Peer, callID string, bus *voipbridge.MediaBus) {
	wa.pumpWhatsAppAudioUntil(ctx, ctx, stop, wire, callID, bus)
}

// The read context can be retired independently. Never cancel the write
// context merely to switch publication modes: a partial IPC frame is fatal.
func (wa *WhatsAppClient) pumpWhatsAppAudioUntil(readCtx, writeCtx context.Context, stop context.CancelFunc, wire *rtcwire.Peer, callID string, bus *voipbridge.MediaBus) {
	// SendContext serializes synchronously; the next iteration may reuse this buffer.
	var pcm [rtcwire.AudioBytes]byte
	for {
		frame, err := bus.NextAudioForTransport(readCtx)
		if err != nil {
			return
		}
		if err = rtcwire.EncodePCMInto(pcm[:], frame.PCM); err != nil {
			continue
		}
		if readCtx.Err() != nil {
			return
		}
		if _, err = wire.SendContextIfCurrent(writeCtx, rtcwire.Message{Type: "whatsapp_audio", CallID: callID, Data: pcm[:]}, frame.Current); err != nil {
			if rtcwire.IsLocalFrameError(err) {
				continue
			}
			stop()
			return
		}
	}
}

type aggregateCameraMonitor struct {
	roleCurrent           func(voipbridge.GroupCameraSource, voipbridge.GroupVideoRole) bool
	cameraStopped         func(voipbridge.GroupCameraSource) bool
	displayed, suppressed voipbridge.GroupCameraSource
}

func (wa *WhatsAppClient) pumpWhatsAppVideoUntil(readCtx, writeCtx context.Context, stop context.CancelFunc, wire *rtcwire.Peer, callID string, bus *voipbridge.MediaBus, camera *aggregateCameraMonitor) {
	var ticker *time.Ticker
	var tick <-chan time.Time
	syncInspection := func() {
		if camera != nil && !camera.displayed.Device.IsEmpty() {
			if ticker == nil {
				ticker = time.NewTicker(150 * time.Millisecond)
				tick = ticker.C
			}
		} else if ticker != nil {
			ticker.Stop()
			ticker, tick = nil, nil
		}
	}
	syncInspection()
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
	}()
	// This consumer alone orders an explicit stop against the last picture
	// written to the worker. RTC wire fields do not identify individual
	// devices in aggregate mode, so never stop a different selected source.
	for {
		frame, err := bus.NextVideoFromWhatsAppOrTick(readCtx, tick)
		if errors.Is(err, voipbridge.ErrVideoInspectionDue) {
			if camera.displayed.Device.IsEmpty() || !camera.cameraStopped(camera.displayed) {
				continue
			}
			if readCtx.Err() != nil {
				return
			}
			// Drain possible dependent frames before announcing the stop.
			// Recheck the provider observation after waiting for the writer.
			bus.RequestVideoResync()
			sent, err := wire.SendContextIfCurrent(writeCtx, rtcwire.Message{Type: "whatsapp_video_state", CallID: callID, State: 6}, func() bool {
				return camera.cameraStopped(camera.displayed)
			})
			if err != nil {
				stop()
				return
			}
			if sent {
				camera.suppressed, camera.displayed = camera.displayed, voipbridge.GroupCameraSource{}
				syncInspection()
			}
			continue
		}
		if err != nil || readCtx.Err() != nil {
			return
		}
		source := frame.GroupCamera
		ownerChanging := camera != nil && !source.Device.IsEmpty() && source != camera.displayed
		if ownerChanging {
			if camera.cameraStopped(source) {
				if source != camera.suppressed {
					bus.RequestVideoResync()
					camera.suppressed = source
				}
				continue
			}
			if source == camera.suppressed {
				// A producer may have built a dependent picture while the
				// camera was off. Do not use it to reopen the decoder.
				bus.RequestVideoResync()
				camera.suppressed = voipbridge.GroupCameraSource{}
				continue
			}
		}
		sent, err := wire.SendContextIfCurrent(writeCtx, rtcwire.Message{Type: "whatsapp_video", CallID: callID, Data: frame.Data, Orientation: frame.Orientation, Timestamp: frame.Timestamp, Generation: frame.Generation}, func() bool {
			return bus.VideoFrameCurrent(frame) &&
				(!ownerChanging || !camera.cameraStopped(source)) &&
				(frame.GroupRole.Revision == 0 || camera == nil || camera.roleCurrent == nil ||
					camera.roleCurrent(source, frame.GroupRole))
		})
		if err != nil {
			if rtcwire.IsLocalFrameError(err) {
				bus.RequestVideoResync()
				continue
			}
			stop()
			return
		}
		if sent && camera != nil && source != camera.displayed {
			camera.displayed = source
			syncInspection()
		}
	}
}
