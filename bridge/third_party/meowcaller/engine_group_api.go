package meowcaller

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

func (e *engine) placeGroupCall(
	ctx context.Context,
	targets []string,
	opts GroupCallOptions,
) (*Call, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/7cb6045001dafd2514f53e85cd8c3e419c13adbe/datasheets/voip-initial-group-call.md#L63-L101
	if err := e.requireRawCallAdapter(); err != nil {
		return nil, err
	}
	self := e.c.wa.Store.GetLID()
	if self.IsEmpty() {
		return nil, errors.New("meowcaller: no own LID on this session")
	}
	selected, err := e.resolveGroupTargets(ctx, targets, self, opts.AvailableOnly)
	if err != nil {
		return nil, err
	}
	groupJID, err := parseOptionalGroupJID(opts.GroupJID)
	if err != nil {
		return nil, err
	}
	participants, err := e.discoverGroupParticipants(ctx, append([]types.JID{self.ToNonAD()}, selected...), opts.AvailableOnly)
	if err != nil {
		return nil, err
	}
	selected = selected[:0]
	for _, member := range participants {
		if member.JID != self.ToNonAD() {
			selected = append(selected, member.JID)
		}
	}
	if len(selected) < 2 {
		return nil, errors.New("at least two reachable remote group members are required")
	}
	callID := newCallID()
	node, err := signaling.BuildInitialGroupOffer(signaling.InitialGroupOfferParams{
		CallID: callID, CallCreator: self, GroupJID: groupJID,
		Participants: participants, Video: opts.Video,
	})
	if err != nil {
		return nil, err
	}
	offerNodeID := e.nextCallNodeID()
	node.Attrs["id"] = offerNodeID
	groupState := selectedGroupCallState(selected)
	groupState.GroupJID = groupJID
	call := &Call{
		eng: e, id: callID, peer: selected[0], phase: CallPhaseCalling,
		groupState: groupState,
	}
	e.mu.Lock()
	m := e.entry(callID)
	m.call = call
	m.selfLID = self.String()
	m.peerLID = selected[0].String()
	m.creator = self
	m.from = types.NewJID(callID, "call")
	m.direction = CallDirectionOutgoing
	m.offerNodeID = offerNodeID
	m.group = true
	m.groupInitialTargets = make(map[types.JID]struct{}, len(selected))
	for _, target := range selected {
		m.groupInitialTargets[target.ToNonAD()] = struct{}{}
	}
	m.explicitAdHoc = opts.strictAdHoc
	m.videoMode = opts.Video
	m.localVideo = opts.Video
	m.remoteVideo = opts.Video
	m.inviteSelfDevice = groupCallDevice{
		JID: self, CapabilityVersion: 1,
		Capability: append([]byte(nil), signaling.CapabilityOffer...),
	}
	e.mu.Unlock()
	if err = e.transmitCallNode(ctx, node); err != nil {
		e.finishCallIfCurrent(call, "offer_failed")
		return nil, fmt.Errorf("meowcaller: send group offer: %w", err)
	}
	e.c.log.Info().
		Str("call_id", callID).
		Int("target_count", len(selected)).
		Bool("video", opts.Video).
		Msg("group offer sent")
	go e.watchOutgoingOfferAck(call, offerNodeID)
	return call, nil
}

func (e *engine) inviteParticipant(ctx context.Context, call *Call, target string) error {
	return e.submitGroupInvite(ctx, call, target, false)
}

func (e *engine) ringParticipant(ctx context.Context, call *Call, target string) error {
	return e.submitGroupInvite(ctx, call, target, true)
}

func (e *engine) submitGroupInvite(ctx context.Context, call *Call, target string, ring bool) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/25eda415afb0f926112ca375c5892b95b4bd6f60/datasheets/voip-group-invite-offer.md#L81-L106
	if err := e.requireRawCallAdapter(); err != nil {
		return err
	}
	if err := e.checkGroupInviteOwner(ctx, call); err != nil {
		return err
	}
	targetLID, err := resolvePeerLID(ctx, e.c.wa, target)
	if err != nil {
		return err
	}
	targetLID = targetLID.ToNonAD()
	if !ring && targetLID == e.c.wa.Store.GetLID().ToNonAD() {
		return errors.New("meowcaller: cannot add this client to its own call")
	}
	if _, _, _, err = e.groupInviteRosterForTarget(call, targetLID, ring); err != nil {
		return err
	}
	targetDevices, err := e.discoverTargetDevices(ctx, targetLID)
	if err != nil {
		return err
	}
	// Device discovery can block while the call ends or the target changes
	// state. Construct the offer only from the current exact owner's roster.
	creator, participants, video, err := e.groupInviteRosterForTarget(call, targetLID, ring)
	if err != nil {
		return err
	}
	node, err := signaling.BuildGroupInviteOffer(signaling.GroupInviteOfferParams{
		CallID: call.ID(), To: targetLID, CallCreator: creator,
		TargetDevices: targetDevices, Participants: participants, Video: video,
	})
	if err != nil {
		return err
	}
	node.Attrs["id"] = e.nextCallNodeID()
	if err = e.checkGroupInviteOwner(ctx, call); err != nil {
		return err
	}
	if err = e.transmitCallNode(ctx, node); err != nil {
		if ring {
			return fmt.Errorf("meowcaller: ring participant: %w", err)
		}
		return fmt.Errorf("meowcaller: add participant: %w", err)
	}
	return nil
}

func (e *engine) groupInviteRosterForTarget(call *Call, target types.JID, ring bool) (types.JID, []signaling.GroupCallParticipant, bool, error) {
	creator, participants, video, err := e.groupInviteRoster(call)
	if err != nil {
		return types.EmptyJID, nil, false, err
	}
	if !ring {
		for _, participant := range participants {
			if participant.JID.ToNonAD() == target {
				return types.EmptyJID, nil, false, errors.New("meowcaller: participant is already in the call roster")
			}
		}
		return creator, participants, video, nil
	}
	found := false
	connected := participants[:0]
	for _, participant := range participants {
		if participant.JID.ToNonAD() == target {
			if participant.State == "connected" {
				return types.EmptyJID, nil, false, errors.New("meowcaller: participant is already connected")
			}
			found = true
		} else if participant.State == "connected" {
			connected = append(connected, participant)
		}
	}
	if !found {
		return types.EmptyJID, nil, false, errors.New("meowcaller: participant is not in the call roster")
	}
	if len(connected) == 0 {
		return types.EmptyJID, nil, false, errors.New("meowcaller: group call has no connected participant roster")
	}
	return creator, connected, video, nil
}

// Call ownership is sampled under the registry lock at every admission
// boundary. Never hold that lock across provider lookup or network writes.
func (e *engine) groupInviteOwnerLocked(call *Call) (*engineCall, error) {
	m := e.mediaCallLocked(call.ID(), call)
	if m == nil || call.State() == CallPhaseEnded {
		return nil, errors.New("meowcaller: call is not active")
	}
	if call.State() != CallPhaseActive {
		return nil, errors.New("meowcaller: call is not connected")
	}
	return m, nil
}

func (e *engine) checkGroupInviteOwner(ctx context.Context, call *Call) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	_, err := e.groupInviteOwnerLocked(call)
	return err
}

func (e *engine) groupInviteRoster(call *Call) (types.JID, []signaling.GroupCallParticipant, bool, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/1ebd064663ac336ff3d1fc65d9baa974148fe73e/datasheets/voip-group-participant-invite.md#L36-L72
	e.mu.Lock()
	defer e.mu.Unlock()
	m, err := e.groupInviteOwnerLocked(call)
	if err != nil {
		return types.EmptyJID, nil, false, err
	}
	if m.creator.IsEmpty() {
		return types.EmptyJID, nil, false, errors.New("meowcaller: call creator is unavailable")
	}
	video := m.localVideo || m.remoteVideo
	if m.groupUpdate != nil {
		return m.creator, signalingParticipantsFromUpdate(*m.groupUpdate), video, nil
	}
	if m.inviteSelfDevice.JID.IsEmpty() || len(m.inviteSelfDevice.Capability) == 0 {
		return types.EmptyJID, nil, false, errors.New("meowcaller: local active device capability is unavailable")
	}
	if m.invitePeerDevice.JID.IsEmpty() || len(m.invitePeerDevice.Capability) == 0 {
		return types.EmptyJID, nil, false, errors.New("meowcaller: peer active device capability is unavailable")
	}
	self, err := types.ParseJID(m.selfLID)
	if err != nil || self.IsEmpty() {
		return types.EmptyJID, nil, false, errors.New("meowcaller: local call identity is unavailable")
	}
	peer, err := types.ParseJID(m.peerLID)
	if err != nil || peer.IsEmpty() {
		return types.EmptyJID, nil, false, errors.New("meowcaller: peer call identity is unavailable")
	}
	participants := []signaling.GroupCallParticipant{
		{
			JID: self.ToNonAD(), State: "connected",
			Devices: []signaling.GroupCallDevice{signalingDeviceFromInternal(m.inviteSelfDevice)},
		},
		{
			JID: peer.ToNonAD(), State: "connected",
			Devices: []signaling.GroupCallDevice{signalingDeviceFromInternal(m.invitePeerDevice)},
		},
	}
	return m.creator, participants, video, nil
}

func signalingParticipantsFromUpdate(update groupCallUpdate) []signaling.GroupCallParticipant {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/1ebd064663ac336ff3d1fc65d9baa974148fe73e/datasheets/voip-group-participant-invite.md#L36-L72
	participants := make([]signaling.GroupCallParticipant, len(update.Participants))
	for i, participant := range update.Participants {
		participants[i] = signaling.GroupCallParticipant{
			JID: participant.JID, PN: participant.PN,
			State: participant.State, Type: participant.Type,
			Devices: make([]signaling.GroupCallDevice, len(participant.Devices)),
		}
		for j, device := range participant.Devices {
			participants[i].Devices[j] = signalingDeviceFromInternal(device)
		}
	}
	return participants
}

func signalingDeviceFromInternal(device groupCallDevice) signaling.GroupCallDevice {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/1ebd064663ac336ff3d1fc65d9baa974148fe73e/datasheets/voip-group-participant-invite.md#L36-L72
	return signaling.GroupCallDevice{
		JID: device.JID, Platform: device.Platform,
		PID: device.PID, HasPID: device.HasPID,
		CapabilityVersion: device.CapabilityVersion,
		Capability:        append([]byte(nil), device.Capability...),
	}
}

func (e *engine) discoverTargetDevices(ctx context.Context, target types.JID) ([]types.JID, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/25eda415afb0f926112ca375c5892b95b4bd6f60/datasheets/voip-group-invite-offer.md#L81-L106
	devices, err := e.c.wa.GetUserDevices(ctx, []types.JID{target})
	if err != nil {
		return nil, fmt.Errorf("meowcaller: call invite device discovery: %w", err)
	}
	if len(devices) == 0 {
		return nil, fmt.Errorf("meowcaller: call invite target %s has no devices", target)
	}
	return devices, nil
}

func (e *engine) resolveGroupTargets(
	ctx context.Context,
	targets []string,
	self types.JID, availableOnly bool,
) ([]types.JID, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ceaa2156015e8f24e09328fb7a9c89203295efff/datasheets/api-initial-group-call.md#L82-L99
	selected := make([]types.JID, 0, len(targets))
	seen := make(map[types.JID]struct{}, len(targets))
	for i, target := range targets {
		participant, err := resolvePeerLID(ctx, e.c.wa, target)
		if err != nil {
			if availableOnly && ctx.Err() == nil {
				continue
			}
			return nil, fmt.Errorf("meowcaller: resolve group target %d: %w", i, err)
		}
		participant = participant.ToNonAD()
		if participant == self.ToNonAD() {
			return nil, fmt.Errorf("meowcaller: group target %d is this client", i)
		}
		if _, exists := seen[participant]; exists {
			continue
		}
		seen[participant] = struct{}{}
		selected = append(selected, participant)
	}
	if len(selected) < 2 {
		return nil, errors.New("meowcaller: group call requires at least two distinct remote targets")
	}
	if len(selected) > 31 && !availableOnly {
		return nil, errors.New("meowcaller: group call supports at most 31 remote targets")
	}
	return selected, nil
}

func (e *engine) discoverGroupParticipants(
	ctx context.Context,
	users []types.JID, availableOnly bool,
) ([]signaling.GroupCallParticipant, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/7cb6045001dafd2514f53e85cd8c3e419c13adbe/datasheets/voip-initial-group-call.md#L63-L101
	devices, err := e.c.wa.GetUserDevices(ctx, users)
	if err != nil {
		return nil, fmt.Errorf("meowcaller: group device discovery: %w", err)
	}
	byUser := make(map[types.JID][]types.JID, len(users))
	for _, device := range devices {
		user := device.ToNonAD()
		byUser[user] = append(byUser[user], device)
	}
	self := e.c.wa.Store.GetLID()
	byUser[self.ToNonAD()] = []types.JID{self}
	participants := make([]signaling.GroupCallParticipant, 0, len(users))
	for _, user := range users {
		user = user.ToNonAD()
		userDevices := byUser[user]
		if len(userDevices) == 0 {
			if availableOnly {
				continue
			}
			return nil, fmt.Errorf("meowcaller: participant %s has no reachable devices", user)
		}
		participant := signaling.GroupCallParticipant{JID: user}
		for _, device := range userDevices {
			groupDevice := signaling.GroupCallDevice{JID: device}
			if device == self {
				groupDevice.CapabilityVersion = 1
				groupDevice.Capability = append([]byte(nil), signaling.CapabilityOffer...)
			}
			participant.Devices = append(participant.Devices, groupDevice)
		}
		participants = append(participants, participant)
		if availableOnly && len(participants) == 32 {
			break
		}
	}
	return participants, nil
}

func parseOptionalGroupJID(raw string) (types.JID, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ceaa2156015e8f24e09328fb7a9c89203295efff/datasheets/api-initial-group-call.md#L82-L96
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return types.EmptyJID, nil
	}
	return parseGroupCallID(raw)
}

func selectedGroupCallState(targets []types.JID) *GroupCallState {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/ceaa2156015e8f24e09328fb7a9c89203295efff/datasheets/api-initial-group-call.md#L97-L104
	state := &GroupCallState{Participants: make([]GroupCallParticipant, len(targets))}
	for i, target := range targets {
		state.Participants[i] = GroupCallParticipant{JID: target, State: "outgoing"}
	}
	return state
}

func (e *engine) createPublicCallLink(ctx context.Context, media callLinkMedia) (*callLinkCreateResult, error) {
	// Source of truth: https://github.com/tulir/whatsmeow/blob/3775fbadf88fdf44ada62ae5c5db5d7cc6f26259/call_link.go#L17-L50
	if err := e.requireRawCallAdapter(); err != nil {
		return nil, err
	}
	requestID := e.nextCallNodeID()
	node, err := signaling.BuildCallLinkCreate(signaling.CallLinkMedia(media), requestID)
	if err != nil {
		return nil, err
	}
	response, err := e.requestCall(ctx, node, requestID)
	if err != nil {
		return nil, err
	}
	link, err := signaling.ParseCallLinkCreateAck(response)
	if err != nil {
		return nil, err
	}
	return &callLinkCreateResult{Token: link.Token, Media: callLinkMedia(link.Media)}, nil
}

func (e *engine) previewPublicCallLink(
	ctx context.Context,
	token string,
	media callLinkMedia,
) (*callLinkPreviewResult, error) {
	// Source of truth: https://github.com/tulir/whatsmeow/blob/3775fbadf88fdf44ada62ae5c5db5d7cc6f26259/call_link.go#L52-L74
	if err := e.requireRawCallAdapter(); err != nil {
		return nil, err
	}
	requestID := e.nextCallNodeID()
	node, err := signaling.BuildCallLinkQuery(token, signaling.CallLinkMedia(media), requestID)
	if err != nil {
		return nil, err
	}
	response, err := e.requestCall(ctx, node, requestID)
	if err != nil {
		return nil, err
	}
	preview, err := signaling.ParseCallLinkQueryAck(response)
	if err != nil {
		return nil, err
	}
	return &callLinkPreviewResult{
		Token: preview.Token, Media: callLinkMedia(preview.Media),
		Creator: preview.Creator, CreatorPN: preview.CreatorPN,
		WaitingRoomEnabled: preview.WaitingRoomEnabled, IsAdmin: preview.IsAdmin,
	}, nil
}

func (e *engine) joinPublicCallLink(
	ctx context.Context,
	token string,
	opts CallLinkOptions,
) (*Call, error) {
	// Source of truth: https://github.com/tulir/whatsmeow/blob/3775fbadf88fdf44ada62ae5c5db5d7cc6f26259/call_link.go#L76-L155
	if err := e.requireRawCallAdapter(); err != nil {
		return nil, err
	}
	media := selectedCallLinkMedia(opts)
	requestID := e.nextCallNodeID()
	node, err := signaling.BuildCallLinkJoin(token, signaling.CallLinkMedia(media), requestID)
	if err != nil {
		return nil, err
	}
	response, err := e.requestCall(ctx, node, requestID)
	if err != nil {
		return nil, err
	}
	joined, err := signaling.ParseCallLinkJoinAck(response)
	if err != nil {
		return nil, err
	}
	if joined.CallID == "" || joined.CallCreator.IsEmpty() || callLinkMedia(joined.Media) != media || (joined.Token != "" && joined.Token != token) || (!joined.InWaitingRoom && joined.Group == nil) {
		return nil, errors.New("meowcaller: invalid call-link join identity or media")
	}
	if joined.Group != nil && !joined.Group.GroupJID.IsEmpty() {
		return nil, errors.New("meowcaller: link join returned a chat-bound group")
	}
	result := callLinkJoinResult{
		Token: joined.Token, Media: callLinkMedia(joined.Media),
		CallID: joined.CallID, CallCreator: joined.CallCreator,
		WaitingRoomEnabled: joined.WaitingRoomEnabled,
		InWaitingRoom:      joined.InWaitingRoom, IsAdmin: joined.IsAdmin,
	}
	if joined.Group != nil {
		update := groupCallUpdateFromSignaling(*joined.Group)
		result.Group = &update
	}
	phase := CallPhaseConnecting
	if result.InWaitingRoom {
		phase = CallPhaseWaitingRoom
	}
	call := &Call{eng: e, id: result.CallID, peer: result.CallCreator, phase: phase}
	waiting := waitingRoomStateFromJoin(&result)
	if joined.Waiting != nil {
		waiting.TransactionID = joined.Waiting.TransactionID
		for _, user := range joined.Waiting.Users {
			waiting.Users = append(waiting.Users, WaitingRoomUser{JID: user.JID, PN: user.PN, State: user.State})
		}
	}
	call.setWaitingRoomState(waiting)

	e.mu.Lock()
	if e.calls[result.CallID] != nil || e.recentlyEnded(result.CallID) || hasEarlyTermination(e.earlyTerminations, types.BasicCallMeta{CallID: result.CallID, From: types.NewJID(result.CallID, "call"), CallCreator: result.CallCreator}, true, time.Now()) {
		e.mu.Unlock()
		return nil, errors.New("meowcaller: link join conflicts with an existing or ended call")
	}
	m := e.entry(result.CallID)
	m.call = call
	m.linkCall = true
	m.linkTokenHash = sha256.Sum256([]byte(token))
	m.linkVideo = opts.Video
	m.explicitAdHoc = true
	m.group = true
	m.selfLID = e.c.wa.Store.GetLID().String()
	m.peerLID = result.CallCreator.String()
	m.creator = result.CallCreator
	m.from = types.NewJID(result.CallID, "call")
	m.direction = CallDirectionOutgoing
	m.videoMode = opts.Video
	m.localVideo = opts.Video
	m.remoteVideo = opts.Video
	self := e.c.wa.Store.GetLID()
	m.inviteSelfDevice = groupCallDevice{
		JID: self, CapabilityVersion: 1,
		Capability: append([]byte(nil), signaling.CapabilityOffer...),
	}
	e.mu.Unlock()
	if result.Group != nil {
		owner := e.applyGroupUpdateOwner(*result.Group, "", false)
		if owner == m && result.Group.RekeyRequested && !result.InWaitingRoom {
			e.answerGroupRekey(ctx, result.CallID, result.Group.TransactionID, m)
		}
	}
	if result.InWaitingRoom && call.State() == CallPhaseWaitingRoom {
		e.startWaitingRoomHeartbeat(result.CallID)
	}
	return call, nil
}

func (e *engine) requestCall(ctx context.Context, node waBinary.Node, requestID string) (*waBinary.Node, error) {
	// Source of truth: https://github.com/tulir/whatsmeow/blob/e9a033b24933681519c70b9237db3e91e93e4265/client.go#L745-L759
	if e.requestCallNode == nil {
		return nil, errors.New("meowcaller: call request transport is unavailable")
	}
	return e.requestCallNode(ctx, node, requestID)
}

func (e *engine) setApprovalRequired(ctx context.Context, callID string, enabled bool) error {
	// Source of truth: https://github.com/tulir/whatsmeow/blob/3775fbadf88fdf44ada62ae5c5db5d7cc6f26259/call_link.go#L316-L386
	if err := e.requireRawCallAdapter(); err != nil {
		return err
	}
	creator, err := e.callControlCreator(callID)
	if err != nil {
		return err
	}
	node := signaling.BuildWaitingRoomToggle(callID, creator, enabled, e.nextCallNodeID())
	return e.transmitCallNode(ctx, node)
}

func (e *engine) controlWaitingParticipant(
	ctx context.Context,
	callID, user string,
	admit bool,
) error {
	// Source of truth: https://github.com/tulir/whatsmeow/blob/3775fbadf88fdf44ada62ae5c5db5d7cc6f26259/call_link.go#L321-L386
	if err := e.requireRawCallAdapter(); err != nil {
		return err
	}
	creator, err := e.callControlCreator(callID)
	if err != nil {
		return err
	}
	jid, err := parseCallTarget(user)
	if err != nil {
		return err
	}
	var node = signaling.BuildWaitingRoomDeny(callID, creator, jid.ToNonAD(), e.nextCallNodeID())
	if admit {
		node = signaling.BuildWaitingRoomAdmit(callID, creator, jid.ToNonAD(), e.nextCallNodeID())
	}
	return e.transmitCallNode(ctx, node)
}

func (e *engine) setHandRaised(callID string, raised bool) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L31-L43
	if err := e.requireRawCallAdapter(); err != nil {
		return err
	}
	creator, err := e.callControlCreator(callID)
	if err != nil {
		return err
	}
	node := signaling.BuildRaiseHand(
		callID,
		types.NewJID(callID, "call"),
		creator,
		e.nextCallNodeID(),
		raised,
	)
	if err = e.transmitCallNode(context.Background(), node); err != nil {
		return err
	}
	e.mu.Lock()
	var call *Call
	if current := e.calls[callID]; current != nil {
		call = current.call
	}
	participant := e.c.wa.Store.GetLID().ToNonAD()
	e.mu.Unlock()
	if call != nil {
		call.dispatchHandRaise(HandRaiseState{Participant: participant, Raised: raised})
	}
	return nil
}

// The bridge entry point carries connection cancellation and an exact call
// handle. Never route a late command by call ID alone.
func (e *engine) setGroupHandRaised(ctx context.Context, call *Call, raised bool) error {
	if err := e.requireRawCallAdapter(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	current := e.calls[call.id]
	if current == nil || current.call != call || !current.group || current.creator.IsEmpty() ||
		e.c == nil || e.c.wa == nil || e.c.wa.Store == nil {
		e.mu.Unlock()
		return errors.New("meowcaller: group hand control unavailable")
	}
	creator := current.creator
	self := e.c.wa.Store.GetLID().ToNonAD()
	call.mu.Lock()
	group := call.groupState
	if call.phase != CallPhaseActive || !connectedHandParticipant(group, self) {
		call.mu.Unlock()
		e.mu.Unlock()
		return errors.New("meowcaller: local participant is not connected")
	}
	transaction := group.TransactionID
	call.mu.Unlock()
	e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	node := signaling.BuildRaiseHand(call.id, types.NewJID(call.id, "call"), creator, e.nextCallNodeID(), raised)
	if err := e.transmitCallNode(ctx, node); err != nil {
		return err
	}
	e.mu.Lock()
	stillCurrent := e.calls[call.id] == current
	e.mu.Unlock()
	if ctx.Err() != nil || !stillCurrent || !call.dispatchHandRaiseAt(HandRaiseState{Participant: self, Raised: raised}, transaction) {
		return errors.New("meowcaller: hand submission completed after ownership changed")
	}
	return nil
}

func (e *engine) setScreenShare(ctx context.Context, call *Call, active bool, screenShareID *uint32) error {
	// The captured non-dual-stream mode uses the primary video SSRC. Both source
	// switches require a fresh IDR, and neither should stop audio or the call.
	if err := e.requireRawCallAdapter(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	current := e.calls[call.id]
	if current == nil || current.call != call || !current.group || current.creator.IsEmpty() ||
		e.c == nil || e.c.wa == nil || e.c.wa.Store == nil {
		e.mu.Unlock()
		return errors.New("meowcaller: group screen-share control unavailable")
	}
	if active && (!current.videoMode || !current.localVideo || current.videoGate) {
		e.mu.Unlock()
		return errors.New("meowcaller: screen share requires active group video")
	}
	creator := current.creator
	self := e.c.wa.Store.GetLID().ToNonAD()
	call.mu.Lock()
	group := call.groupState
	if call.phase != CallPhaseActive || !connectedHandParticipant(group, self) {
		call.mu.Unlock()
		e.mu.Unlock()
		return errors.New("meowcaller: local participant is not connected")
	}
	transaction := group.TransactionID
	call.mu.Unlock()
	e.mu.Unlock()
	state := signaling.ScreenShareStopped
	if active {
		state = signaling.ScreenShareStarted
	}
	node := signaling.BuildScreenShare(call.id, types.NewJID(call.id, "call"), creator, e.nextCallNodeID(), state, screenShareID)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.transmitCallNode(ctx, node); err != nil {
		return err
	}
	e.mu.Lock()
	stillCurrent := e.calls[call.id] == current
	e.mu.Unlock()
	if ctx.Err() != nil || !stillCurrent || !call.dispatchScreenShareAt(ScreenShareState{
		Participant: self, Active: active, Version: 2,
		ScreenShareID: valueOrZero(screenShareID), HasScreenShareID: screenShareID != nil,
	}, transaction) {
		return errors.New("meowcaller: screen-share submission completed after ownership changed")
	}
	call.requestVideoKeyframe()
	return nil
}

func (e *engine) callControlCreator(callID string) (types.JID, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/699185f41519da3177c17ea6a10f9d4aa48b6941/datasheets/voip-group-call-state.md#L62-L68
	e.mu.Lock()
	defer e.mu.Unlock()
	m := e.calls[callID]
	if m == nil || m.call == nil || m.call.State() == CallPhaseEnded || m.creator.IsEmpty() {
		return types.EmptyJID, errors.New("meowcaller: group call is not active")
	}
	return m.creator, nil
}

func (e *engine) startWaitingRoomHeartbeat(callID string) {
	// Source of truth: https://github.com/tulir/whatsmeow/blob/3775fbadf88fdf44ada62ae5c5db5d7cc6f26259/call_link.go#L215-L259
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || m.call == nil || !m.linkCall || m.linkAdmitted || m.call.State() != CallPhaseWaitingRoom || m.waitingRoomCancel != nil {
		e.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.waitingRoomCancel = cancel
	creator := m.creator
	e.mu.Unlock()
	interval := e.waitingRoomHeartbeatInterval
	if interval <= 0 {
		interval = waitingRoomHeartbeatInterval
	}
	go func() {
		// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/694e8185d12493f7f3d5f09082e647da8b0f91ec/src/client/voip.rs#L2020-L2085
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		failures := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				node := signaling.BuildWaitingRoomHeartbeat(callID, creator, e.nextCallNodeID())
				err := e.transmitCallNode(ctx, node)
				if ctx.Err() != nil {
					return
				}
				if err == nil {
					failures = 0
					continue
				}
				failures++
				e.c.log.Warn().Err(err).Str("call_id", callID).Int("consecutive_failures", failures).
					Msg("waiting-room heartbeat failed")
				if failures >= waitingRoomHeartbeatMaxFailures {
					e.finishCall(callID, "waiting_room_heartbeat_failed")
					return
				}
			}
		}
	}()
}

const (
	// waitingRoomHeartbeatInterval is WA Web's heartbeat_interval_s default
	// (WAWebABPropsConfigs, bundle 1057172481: heartbeat_interval_s [1430, "int", 10]).
	waitingRoomHeartbeatInterval = 10 * time.Second
	// waitingRoomHeartbeatMaxFailures consecutive send failures end the pending
	// join instead of leaving it waiting with no heartbeat reaching the server.
	waitingRoomHeartbeatMaxFailures = 3
)

func valueOrZero(value *uint32) uint32 {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L44-L56
	if value == nil {
		return 0
	}
	return *value
}
