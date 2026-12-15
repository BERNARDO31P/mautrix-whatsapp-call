package connector

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// callingAttachment owns optional call state for one existing WhatsApp login.
// The connector owns its session, portals and message pipeline. This adapter
// attaches to that session and never creates or takes ownership of a second one.
type callingAttachment struct {
	callManager             *voipbridge.Manager
	callNotices             callNoticeQueue
	voipClient              *meowcaller.Client
	voipCallsMu             sync.RWMutex
	voipGeneration          uint64
	voipAdmissionOpen       bool
	voipExplicitStop        bool
	voipConnectionWork      map[*voipDialAttempt]struct{}
	voipDialAttempts        map[*voipDialAttempt]struct{}
	voipCalls               map[string]*meowcaller.Call
	voipReactionFeeds       map[string]*rtcReactionFeed
	voipMedia               map[string]*voipbridge.MediaBus
	voipGatewayCancel       map[string]context.CancelFunc
	rtcReconnectRefresh     rtcRefreshCoalescer
	rtcProbeLifetime        rtcProbeLifetime
	rtcCallLinkBusy         atomic.Bool
	rtcGroupParticipantBusy atomic.Bool
	rtcGroupHandBusy        atomic.Bool
	// Immutable for this loaded login: background sync must never own a
	// socket which was configured to serve foreground calls.
	rtcForegroundCalls bool
}

// matrixCallingAttachment keeps the Matrix side of calling out of the
// connector's messaging, login loading and database initialization.
type matrixCallingAttachment struct {
	rtcMu               sync.Mutex
	rtcOutgoing         map[string]rtcOutgoingSession
	rtcMembers          map[string]rtcMemberRecord
	rtcMembersNextSweep time.Time
	rtcMSCWithdrawals   map[rtcMSCMemberKey]time.Time
	rtcColdBlockedUntil time.Time
	rtcColdLookups      map[string]struct{}
	rtcMemberWaiters    map[string]map[chan struct{}]struct{}
	rtcPendingInvites   map[string]rtcPendingInvite
	rtcLinkRooms        rtcLinkRooms[*WhatsAppClient]
}

func (wa *WhatsAppConnector) attachMatrixCallingEvents() {
	if wa.Config.ExperimentalWhatsAppVoIP && wa.Config.RTCGatewaySocket != "" {
		wa.initMatrixRTCEvents()
	}
}

func newCallingAttachment(cfg *Config, background bool) callingAttachment {
	// RunOnce marks the bridge as background before loading logins.
	var manager *voipbridge.Manager
	if cfg.CallEventTracking || cfg.ExperimentalWhatsAppVoIP {
		manager = voipbridge.NewManager()
	}
	return callingAttachment{
		callManager:        manager,
		rtcForegroundCalls: cfg.ExperimentalWhatsAppVoIP && !background,
	}
}

func (wa *WhatsAppClient) whatsAppTransportLogger() waLog.Logger {
	log := wa.UserLogin.Log.With().Str("component", "whatsmeow").Logger()
	// A linked login can receive raw call stanzas even with calls disabled.
	return rtcProtocolLogger{Logger: waLog.Zerolog(log)}
}

func (wa *WhatsAppClient) attachForegroundCalls() {
	if wa.rtcForegroundCalls {
		// Install raw call/ack interception before the WhatsApp connection opens.
		wa.initExperimentalVoIP()
	}
}

func (a *callingAttachment) checkBackgroundCallingOwnership() error {
	// This method owns a temporary socket and defers Disconnect, which
	// also tears down all VoIP calls. Reject mixed-mode use before changing
	// the shared client payload, waiter, proxy, or socket.
	if a.rtcForegroundCalls {
		return errors.New("background sync cannot take ownership of a foreground calling login")
	}
	return nil
}

func (wa *WhatsAppClient) stopCallingRefresh() {
	wa.rtcProbeLifetime.stop()
	wa.rtcReconnectRefresh.stop()
}

func (wa *WhatsAppClient) stopForegroundCallingWork() {
	wa.stopVoIPAdmission()
	wa.stopCallingRefresh()
}

func (wa *WhatsAppClient) onCallingPortalViewed(ctx context.Context, portal *bridgev2.Portal) {
	if wa.Main.Config.RTCGatewaySocket != "" && portal != nil && portal.OtherUserID != "" {
		go wa.refreshMatrixRTCCallPermission(context.WithoutCancel(ctx), portal)
	}
}

func (wa *WhatsAppClient) refreshCallingAfterConnect(ctx context.Context) {
	if wa.Main.Config.RTCGatewaySocket != "" {
		wa.startRTCConnectionWork(context.WithoutCancel(ctx), func(probeCtx context.Context) {
			if wa.Main.Config.ExperimentalWhatsAppVoIP {
				// Refresh expired capability observations even on long-lived sockets.
				wa.rtcReconnectRefresh.scheduleWithExpiry(probeCtx, wa.refreshMatrixRTCExistingDMPortals, 15*time.Minute, matrixRTCCallAvailabilityCache, string(wa.UserLogin.ID))
			} else {
				wa.rtcReconnectRefresh.request(probeCtx, wa.refreshMatrixRTCExistingDMPortals)
			}
		})
	}
}

// handleWhatsAppCallingEvent consumes only call-specific events. Their
// optional notices cannot veto dispatch to WhatsMeow's real call handler.
func (wa *WhatsAppClient) handleWhatsAppCallingEvent(ctx context.Context, rawEvt any) bool {
	switch evt := rawEvt.(type) {
	case *events.CallOffer:
		wa.trackWACallEvent(evt.BasicCallMeta, "offer", "")
		wa.handleWACallStart(ctx, evt.GroupJID, evt.CallCreator, evt.CallCreatorAlt, evt.CallID, "", evt.Timestamp)
	case *events.CallOfferNotice:
		wa.trackWACallEvent(evt.BasicCallMeta, "offer-notice", "")
		wa.handleWACallStart(ctx, evt.GroupJID, evt.CallCreator, evt.CallCreatorAlt, evt.CallID, evt.Type, evt.Timestamp)
	case *events.CallTerminate:
		wa.trackWACallEvent(evt.BasicCallMeta, "terminate", evt.Reason)
	case *events.CallReject:
		wa.trackWACallEvent(evt.BasicCallMeta, "reject", "remote-rejected")
	case *events.CallAccept:
		wa.trackWACallEvent(evt.BasicCallMeta, "accept", "")
	case *events.CallPreAccept:
		wa.trackWACallEvent(evt.BasicCallMeta, "preaccept", "")
	case *events.CallRelayLatency, *events.CallTransport, *events.UnknownCallEvent:
		// Call transport events are handled by the VoIP engine.
	default:
		return false
	}
	return true
}

const callEventMaxAge = 15 * time.Minute

func (wa *WhatsAppClient) handleWACallStart(ctx context.Context, group, sender, senderAlt types.JID, id, callType string, ts time.Time) {
	if !wa.Main.Config.CallStartNotices || time.Since(ts) > callEventMaxAge {
		return
	}
	// These are the identities of this event's login. The asynchronous task
	// must not read the mutable client pointer or fallback identity after logout.
	device := wa.Device
	if device == nil {
		return
	}
	ownPN, ownLID, previousLIDs := device.GetJID(), device.GetLID(), wa.previousOwnLIDs
	if !wa.callNotices.enqueue(ctx, func(workCtx context.Context) {
		if time.Since(ts) > callEventMaxAge {
			return
		}
		resolveDevice := func() *store.Device { return device }
		isOwn := func(jid types.JID) bool {
			return (jid.Server == types.DefaultUserServer && jid.User == ownPN.User) ||
				(jid.Server == types.HiddenUserServer && jid.User == ownLID.User) ||
				(previousLIDs != nil && previousLIDs.Has(jid.ToNonAD()))
		}
		wa.sendWACallNotice(workCtx, group, sender, senderAlt, id, callType, ts, resolveDevice, isOwn)
	}) {
		wa.UserLogin.Log.Debug().Str("call_id", id).Msg("Optional WhatsApp call notice queue unavailable")
	}
}

func (wa *WhatsAppClient) sendWACallNotice(ctx context.Context, group, sender, senderAlt types.JID, id, callType string, ts time.Time,
	device func() *store.Device, isOwn func(types.JID) bool,
) {
	if sender.Server == types.DefaultUserServer && senderAlt.IsEmpty() {
		senderAlt, _ = device().LIDs.GetLIDForPN(ctx, sender)
	}
	if sender.Server == types.DefaultUserServer && senderAlt.Server == types.HiddenUserServer {
		wa.UserLogin.Log.Debug().
			Stringer("lid", senderAlt).
			Stringer("pn", sender).
			Str("call_id", id).
			Msg("Forced phone number caller to LID in incoming call")
		sender, senderAlt = senderAlt, sender
	}
	chat := group
	if chat.IsEmpty() {
		chat = sender
	}
	if ctx.Err() != nil {
		return
	}
	eventSender := wa.makeEventSenderWith(ctx, sender, device, isOwn)
	if ctx.Err() != nil {
		return
	}
	queued := wa.UserLogin.QueueRemoteEvent(&simplevent.Message[string]{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventMessage,
			LogContext:   nil,
			PortalKey:    wa.makeWAPortalKey(chat),
			Sender:       eventSender,
			CreatePortal: true,
			Timestamp:    ts,
			StreamOrder:  ts.Unix(),
		},
		Data:               callType,
		ID:                 waid.MakeFakeMessageID(chat, sender, "call-"+id),
		ConvertMessageFunc: convertCallStart,
	}).Success
	if !queued {
		// The optional notice cannot veto Whatsmeow dispatch to the
		// later call handler. Ordinary message acknowledgement is separate.
		wa.UserLogin.Log.Warn().Str("call_id", id).Msg("Could not queue optional WhatsApp call notice")
	}
}

func convertCallStart(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, callType string) (*bridgev2.ConvertedMessage, error) {
	text := "Incoming call. Use the WhatsApp app to answer."
	if callType != "" {
		text = fmt.Sprintf("Incoming %s call. Use the WhatsApp app to answer.", callType)
	}
	return &bridgev2.ConvertedMessage{
		Parts: []*bridgev2.ConvertedMessagePart{{
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType: event.MsgText,
				Body:    text,
				BeeperActionMessage: &event.BeeperActionMessage{
					Type:     event.BeeperActionMessageCall,
					CallType: event.BeeperActionMessageCallType(callType),
				},
			},
		}},
	}, nil
}

// trackWACallEvent is only lifecycle instrumentation. It does NOT place, answer,
// forward or advertise a MatrixRTC call. The existing WhatsApp notices remain intact.
func (wa *WhatsAppClient) trackWACallEvent(meta types.BasicCallMeta, eventType, reason string) {
	if (!wa.Main.Config.CallEventTracking && !wa.Main.Config.ExperimentalWhatsAppVoIP) || wa.callManager == nil || meta.CallID == "" {
		return
	}
	id := voipbridge.ID{LoginID: string(wa.UserLogin.ID), CallID: meta.CallID}
	if !meta.Timestamp.IsZero() && time.Since(meta.Timestamp) > callEventMaxAge && eventType != "terminate" {
		return
	}
	var err error
	switch eventType {
	case "offer", "offer-notice":
		chat := meta.GroupJID
		if chat.IsEmpty() {
			chat = meta.CallCreator
		}
		if chat.IsEmpty() {
			return
		}
		_, err = wa.callManager.Start(id, chat.ToNonAD().String(), voipbridge.Incoming)
	case "accept", "preaccept":
		_, err = wa.callManager.Transition(id, voipbridge.Connecting)
	case "terminate", "reject":
		_, err = wa.callManager.End(id, reason)
	default:
		return
	}
	wa.callManager.PruneEnded(30 * time.Minute)
	if err != nil {
		wa.UserLogin.Log.Debug().Err(err).Str("call_id", meta.CallID).Str("call_event", eventType).Msg("Unmatched or out-of-order WhatsApp call event")
	} else {
		wa.UserLogin.Log.Debug().Str("call_id", meta.CallID).Str("call_event", eventType).Msg("Tracked WhatsApp call event (MatrixRTC media not connected)")
	}
}
