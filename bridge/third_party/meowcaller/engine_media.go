package meowcaller

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller/diag"
	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/srtp"
	"github.com/purpshell/meowcaller/stun"
	"github.com/rs/zerolog"
)

// The live-relay media loop: connect+allocate to the elected relay, then run the
// per-frame send/recv loop. Outbound pulls frames from the Call's Player (silence when
// idle), encodes via the selected codec + ProtectAudio, and sends to the relay; inbound classifies
// relay packets, unprotects+decodes RTP, and writes to the Call's sink.

const (
	groupRegistryInstallMaxAttempts = 32
	groupRegistryInstallBackoff     = 5 * time.Millisecond
)

type videoReceiveState struct {
	participantEpoch     ParticipantMediaEpoch
	directCameraRevision uint64
	role                 GroupVideoRole
	feedback             *videoFeedbackTicket
	assembler            rtp.H264AccessUnitAssembler
	reorder              rtp.VideoReorder
	orientation          int
}

// A newly attached receiver has no decoder history, even if the relay is
// already forwarding an established video stream.
func newVideoReceiveState() *videoReceiveState {
	s := &videoReceiveState{orientation: -1}
	s.assembler.RequireKeyframe()
	return s
}

// The new relay generation needs its own packet history, keyframe request
// and orientation. Closures for old pictures only retain the retired state.
func (s *videoReceiveState) nextRelayGeneration() *videoReceiveState {
	next := newVideoReceiveState()
	next.participantEpoch = s.participantEpoch
	next.directCameraRevision = s.directCameraRevision
	next.role = s.role
	return next
}

func (s *videoReceiveState) publishOrientation(sink VideoSink) {
	if oriented, ok := sink.(VideoOrientationSink); ok {
		// Annotate the exact picture. A replaced sink, or a different
		// participant using the same sink, may not know our last value.
		oriented.SetOrientation(videoFrameOrientation(s.orientation))
	}
}

// A discarded access unit may have been a reference frame. Do not resume
// forwarding dependent frames to a consumer with missing decoder history.
func (s *videoReceiveState) noteVideoDelivery(delivered bool) {
	if !delivered {
		s.assembler.RequireKeyframe()
	}
}

// maybeStartMedia launches the media loop for callID once both the callKey and the relay
// endpoint are known. It is idempotent — the loop starts exactly once per call.
func (e *engine) maybeStartMedia(callID string) {
	e.maybeStartMediaMatching(callID, nil)
}

func (e *engine) maybeStartMediaMatching(callID string, expected *engineCall) {
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || m.started || (expected != nil && m != expected) || (m.linkCall && !m.linkAdmitted) {
		e.mu.Unlock()
		return
	}
	if m.group && (!m.hasGroupEpoch || len(m.groupRawEpoch) != 32 ||
		m.groupUpdate == nil || m.groupUpdate.Relay == nil) {
		e.c.log.Debug().
			Str("call_id", callID).
			Bool("has_group_epoch", m.hasGroupEpoch).
			Int("group_epoch_bytes", len(m.groupRawEpoch)).
			Bool("has_group_update", m.groupUpdate != nil).
			Bool("has_group_relay", m.groupUpdate != nil && m.groupUpdate.Relay != nil).
			Msg("group media prerequisites incomplete")
		e.mu.Unlock()
		return
	}
	if !m.group && len(mediaRelayCandidates(m.relay, m.direction == CallDirectionIncoming, false)) == 0 {
		e.c.log.Debug().Str("call_id", callID).Msg("waiting for usable direct relay allocation")
		e.mu.Unlock()
		return
	}
	if !m.group && len(m.callKey) == 0 {
		e.mu.Unlock()
		return
	}
	rd := m.relay
	if m.group {
		groupRelay, err := groupRelayData(*m.groupUpdate, m.direction == CallDirectionIncoming)
		if err != nil {
			e.mu.Unlock()
			e.c.log.Debug().Err(err).Str("call_id", callID).Msg("group media is waiting for an authoritative relay")
			return
		}
		rd = groupRelay
	}
	if rd == nil {
		e.mu.Unlock()
		return
	}
	m.started = true
	m.stopOfferWatchdog()
	mctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	call := m.call
	var callKey []byte
	if m.group {
		callKey = append([]byte(nil), m.groupRawEpoch...)
	} else {
		callKey = append([]byte(nil), m.callKey...)
	}
	selfLID, peerLID := m.selfLID, m.peerLID
	inbound := m.direction == CallDirectionIncoming
	e.mu.Unlock()

	if call != nil {
		call.advancePhase(CallPhaseConnecting)
	}
	e.c.log.Info().Str("call_id", callID).Msg("starting media")
	go func() {
		defer clear(callKey)
		err := e.runMedia(mctx, callID, call, callKey, selfLID, peerLID, rd, inbound)
		if err != nil {
			e.c.log.Warn().Err(err).Str("call_id", callID).Msg("media ended")
		}
		if mctx.Err() == nil {
			e.terminateAfterMediaLoss(callID, m)
		}
	}()
}

// terminateAfterMediaLoss ends a call whose media loop stopped on its own (the
// relay dropped, a send or reconnect failed) rather than through a local end. The
// peer gets a bare <terminate> so it does not sit on "Reconnecting" until its own
// timeout. Nothing is sent once the call has ended or been replaced.
func (e *engine) terminateAfterMediaLoss(callID string, owner *engineCall) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/src/voip_control/wacore_backend.rs#L436-L452 and https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/wacore/src/voip_control/registry.rs#L3811-L3825
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || m != owner || m.call == nil {
		e.mu.Unlock()
		return
	}
	call := m.call
	e.mu.Unlock()
	if err := e.endLocallyWithReason(call, false, "media_failed"); err != nil {
		e.c.log.Warn().Err(err).Str("call_id", callID).Msg("media failure terminal settlement unconfirmed")
	}
}

// connectAndAllocate opens the relay DataChannel and sends the STUN allocate, returning
// the channel and the allocate bytes (re-sent by the keepalive).
//
// Requires live relay validation.
// Check allocation prerequisites before spending a transport attempt.
func usableRelayEndpoint(rd *relayData, ep *relayEndpoint) bool {
	if rd == nil || ep == nil || len(rd.relayKeyASCII) == 0 ||
		uint64(ep.tokenID) >= uint64(len(rd.relayTokens)) || len(rd.relayTokens[ep.tokenID]) == 0 || len(ep.addresses) == 0 {
		return false
	}
	addr := ep.addresses[0]
	ip := net.ParseIP(addr.ipv4)
	return addr.port != 0 && ip != nil && ip.To4() != nil && !ip.IsUnspecified() && !ip.IsMulticast()
}

// Keep existence checks and ranked allocation attempts on the same relay class.
func sameMediaRelayClass(ep, preferred *relayEndpoint, inbound bool) bool {
	return !(inbound && preferred.isFNA && !ep.isFNA) && !(!inbound && !preferred.isFNA && ep.isFNA)
}

// hasDirectMediaRelayCandidate needs neither retry ordering nor deduplication.
// The first usable endpoint proves that the ranked direct list is nonempty.
func hasDirectMediaRelayCandidate(rd *relayData, inbound bool) bool {
	if rd == nil {
		return false
	}
	preferred := getMediaRelayEndpoint(rd, inbound)
	if preferred == nil {
		return false
	}
	if usableRelayEndpoint(rd, preferred) {
		return true
	}
	for i := range rd.endpoints {
		ep := &rd.endpoints[i]
		if ep != preferred && sameMediaRelayClass(ep, preferred, inbound) && usableRelayEndpoint(rd, ep) {
			return true
		}
	}
	return false
}

func mediaRelayCandidates(rd *relayData, inbound, group bool) []*relayEndpoint {
	if rd == nil {
		return nil
	}
	preferred := getMediaRelayEndpoint(rd, inbound)
	if preferred == nil {
		return nil
	}
	if group {
		// Group subscription updates are bound to the elected relay.
		return []*relayEndpoint{preferred}
	}
	candidates := make([]*relayEndpoint, 0, 3)
	// The parser can receive repeated te2 entries. Identical transport and
	// allocation inputs must not consume multiple slots in the retry budget.
	// Distinct tokens at the same address remain independent allocations.
	type candidateKey struct {
		ip      string
		port    uint16
		tokenID uint32
	}
	seen := make(map[candidateKey]bool, 3)
	add := func(ep *relayEndpoint) {
		if !usableRelayEndpoint(rd, ep) {
			return
		}
		addr := ep.addresses[0]
		key := candidateKey{net.ParseIP(addr.ipv4).To4().String(), addr.port, ep.tokenID}
		if !seen[key] {
			seen[key] = true
			candidates = append(candidates, ep)
		}
	}
	add(preferred)
	// Keep the elected relay class. An inbound FNA relay cannot be replaced
	// by a non-FNA endpoint that does not carry the caller's media.
	for i := range rd.endpoints {
		ep := &rd.endpoints[i]
		if ep == preferred || !sameMediaRelayClass(ep, preferred, inbound) {
			continue
		}
		add(ep)
		if len(candidates) == 3 {
			break
		}
	}
	return candidates
}

// relayInitialSetup retains the early direct relay packets for the ordinary
// media reader. A received packet is not itself proof of allocation or media.
type relayInitialSetup struct {
	channel      *relay.RelayMediaChannel
	endpoint     *relayEndpoint
	allocation   []byte
	firstPackets [][]byte
	pingTx       *[12]byte
}

func (e *engine) connectAndAllocate(ctx context.Context, rd *relayData, streamSsrcs [9]uint32, inbound, group bool) (relayInitialSetup, error) {
	candidates := mediaRelayCandidates(rd, inbound, group)
	return tryRelayCandidates(ctx, candidates, func(ep *relayEndpoint, timeout time.Duration) (relayInitialSetup, error) {
		return e.connectAndAllocateEndpoint(ctx, rd, streamSsrcs, ep, group, timeout)
	}, func(attempt int, ep *relayEndpoint, err error) {
		e.c.log.Warn().Err(err).Int("attempt", attempt).Int("candidates", len(candidates)).Str("relay_name", ep.relayName).Msg("relay setup attempt failed")
	}, func(setup relayInitialSetup) {
		if setup.channel != nil {
			_ = setup.channel.Abort()
		}
	})
}

func (e *engine) connectAndAllocateEndpoint(ctx context.Context, rd *relayData, streamSsrcs [9]uint32, ep *relayEndpoint, group bool, timeout time.Duration) (relayInitialSetup, error) {
	log := e.c.log
	if !usableRelayEndpoint(rd, ep) {
		return relayInitialSetup{}, fmt.Errorf("relay endpoint or allocation credentials are incomplete")
	}
	addr := &net.UDPAddr{IP: net.ParseIP(ep.addresses[0].ipv4), Port: int(ep.addresses[0].port)}
	log.Info().Str("relay_name", ep.relayName).Str("addr", addr.String()).Msg("connecting media transport to relay")
	e.c.diag.Emit("relay", map[string]any{
		"event": "endpoint", "relay_name": ep.relayName,
		"ipv4": ep.addresses[0].ipv4, "port": ep.addresses[0].port, "token_id": ep.tokenID,
	})
	// The allocation always uses the signalled address, not the alternate transport port.
	endpointXor, ok := stun.EncodeXorRelayEndpoint(ep.addresses[0].ipv4, ep.addresses[0].port, log)
	if !ok {
		return relayInitialSetup{}, fmt.Errorf("bad endpoint XOR")
	}
	e.c.diag.Emit("relay", map[string]any{
		"event": "keying", "token_id": ep.tokenID, "token_count": len(rd.relayTokens),
		"relay_key_bytes": len(rd.relayKeyASCII), "token_bytes": len(rd.relayTokens[ep.tokenID]),
	})
	connectCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	setup, _, err := dialDirectRelayPorts(connectCtx, ep.addresses[0].port, group, func(dialCtx context.Context, port uint16) (relayInitialSetup, error) {
		target := &net.UDPAddr{IP: addr.IP, Port: int(port)}
		log.Debug().Str("addr", target.String()).Uint16("advertised_port", ep.addresses[0].port).Msg("dialing relay transport port")
		ch, err := awaitRelayConnection(dialCtx, func() (*relay.RelayMediaChannel, error) {
			return relay.ConnectRelayMediaContext(dialCtx, target, relay.WithLogger(log), relay.WithPacketConn(e.c.mediaPacketConn), relay.WithPublicIPv4(e.c.publicRelayIPv4))
		}, func(ch *relay.RelayMediaChannel) {
			if ch != nil {
				_ = ch.Abort()
			}
		})
		if err != nil {
			return relayInitialSetup{}, err
		}
		keep := false
		defer func() {
			if !keep {
				_ = ch.Abort()
			}
		}()
		stopAllocate := ch.WatchCancellation(dialCtx)
		defer stopAllocate()
		if err := relayContextError(dialCtx); err != nil {
			return relayInitialSetup{}, err
		}
		log.Info().Str("relay_name", ep.relayName).Uint16("transport_port", port).Uint16("advertised_port", ep.addresses[0].port).Msg("relay DataChannel open")
		var tx [12]byte
		if _, err := rand.Read(tx[:]); err != nil {
			return relayInitialSetup{}, fmt.Errorf("generate relay allocation transaction ID: %w", err)
		}
		allocation := stun.BuildWasmStunAllocateRequestWithStreamSsrcs(tx, rd.relayTokens[ep.tokenID], endpointXor, streamSsrcs, rd.relayKeyASCII, log)
		if _, err := ch.Send(allocation); err != nil {
			return relayInitialSetup{}, fmt.Errorf("allocate send: %w", err)
		}
		log.Info().Int("bytes", len(allocation)).Msg("sent STUN allocate")
		e.c.diag.Emit("stun", map[string]any{"event": "allocate_sent", "bytes": len(allocation), "tx_id_hex": hex.EncodeToString(tx[:]), "stream_ssrcs": streamSsrcs})
		result := relayInitialSetup{channel: ch, endpoint: ep, allocation: allocation}
		if !group {
			var ptx [12]byte
			if _, err := rand.Read(ptx[:]); err != nil {
				return relayInitialSetup{}, fmt.Errorf("generate relay consent transaction ID: %w", err)
			}
			ping := stun.BuildWhatsappPing(ptx, log)
			if _, err := ch.Send(ping[:]); err != nil {
				return relayInitialSetup{}, fmt.Errorf("initial relay consent ping: %w", err)
			}
			e.c.diag.Emit("stun", map[string]any{"event": "consent_ping_sent", "tx_id_hex": hex.EncodeToString(ptx[:]), "ping_hex": hex.EncodeToString(ping[:])})
			result.pingTx = &ptx
			packets, err := awaitRelayPackets(dialCtx, ch.Recv, ch.WatchCancellation, func(packet []byte) (bool, error) {
				// A matching allocation result is decisive. A binding request or
				// early media must reach the normal reader without waiting for an
				// acknowledgement that the relay might not send first.
				if mt, ok := stun.StunMessageType(packet); ok {
					switch mt {
					case stun.MsgAllocateSuccess, stun.MsgAllocateError:
						if got, ok := stun.StunTransactionID(packet); ok && bytes.Equal(got, tx[:]) {
							if mt == stun.MsgAllocateSuccess {
								return true, nil
							}
							e.c.diag.Emit("stun", map[string]any{"event": "allocation_response", "success": false, "transport_port": port})
							if code, ok := stun.ParseStunErrorCode(packet, log); ok {
								return false, fmt.Errorf("direct relay allocation rejected: STUN error %d", code)
							}
							return false, fmt.Errorf("direct relay allocation rejected")
						}
					case stun.MsgBindingRequest:
						return true, nil
					}
					return false, nil
				}
				kind := relay.ClassifyRelayPacket(packet)
				return kind == relay.RelayPacketRtp || kind == relay.RelayPacketRtcp, nil
			})
			if err != nil {
				e.c.diag.Emit("stun", map[string]any{"event": "allocation_preflight_failed", "transport_port": port, "error": err.Error()})
				return relayInitialSetup{}, fmt.Errorf("direct relay allocation receive: %w", err)
			}
			result.firstPackets = packets
		}
		if !stopAllocate() || dialCtx.Err() != nil {
			return relayInitialSetup{}, relayContextError(dialCtx)
		}
		ch.BindLifetime(ctx)
		keep = true
		return result, nil
	})
	if err != nil {
		return relayInitialSetup{}, fmt.Errorf("relay setup: %w", err)
	}
	return setup, nil
}

// migrateGroupRelay prepares the replacement before changing link ownership.
// ApplyWithSubscriptions serializes allocation state and commits it only after
// the callback has submitted the allocation and installed the new channel.
func (e *engine) migrateGroupRelay(ctx context.Context, callID string, call *Call, link *relayLink,
	target *relayEndpoint, snapshot *groupCallUpdate, allocation *groupRelayAllocateState,
	streamSSRCs [9]uint32, appDataSSRC uint32, pids []uint32, consent *relayConsentTransactions, inbound bool) (bool, error) {
	if target == nil || snapshot == nil || snapshot.Relay == nil {
		return false, fmt.Errorf("missing relay migration snapshot")
	}
	rd, err := groupRelayData(*snapshot, inbound)
	if err != nil || !usableRelayEndpoint(rd, target) {
		return false, fmt.Errorf("incomplete replacement relay allocation")
	}
	addr := &net.UDPAddr{IP: net.ParseIP(target.addresses[0].ipv4), Port: int(target.addresses[0].port)}
	setupCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	candidate, err := awaitRelayConnection(setupCtx, func() (*relay.RelayMediaChannel, error) {
		return relay.ConnectRelayMediaContext(setupCtx, addr, relay.WithLogger(e.c.log), relay.WithPacketConn(e.c.mediaPacketConn), relay.WithPublicIPv4(e.c.publicRelayIPv4))
	}, func(ch *relay.RelayMediaChannel) {
		if ch != nil {
			_ = ch.Abort()
		}
	})
	if err != nil {
		return false, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = candidate.Abort()
		}
	}()
	stopSetup := candidate.WatchCancellation(setupCtx)
	defer stopSetup()
	var allocationTx, pingTx [12]byte
	if _, err = rand.Read(allocationTx[:]); err != nil {
		return false, err
	}
	if _, err = rand.Read(pingTx[:]); err != nil {
		return false, err
	}
	ping := stun.BuildWhatsappPing(pingTx, e.c.log)
	var retired relayChannel
	var video *videoSender
	sent, err := allocation.ApplyWithSubscriptions(target, snapshot.Relay, snapshot.TransactionID, streamSSRCs, appDataSSRC, pids, allocationTx, func(packet []byte) error {
		if _, err := candidate.Send(packet); err != nil {
			return err
		}
		if _, err := candidate.Send(ping[:]); err != nil {
			return err
		}
		if !stopSetup() || setupCtx.Err() != nil {
			if err := relayContextError(setupCtx); err != nil {
				return err
			}
			return context.Canceled
		}
		candidate.BindLifetime(ctx)
		e.mu.Lock()
		defer e.mu.Unlock()
		owner := e.mediaCallLocked(callID, call)
		if ctx.Err() != nil || owner == nil || !owner.group {
			return fmt.Errorf("relay migration owner ended")
		}
		if owner.groupUpdate != snapshot {
			return errGroupRelaySnapshotSuperseded
		}
		var installErr error
		retired, installErr = link.installWithRegistration(candidate, target, func(generation uint64) {
			consent.remember(pingTx, generation, time.Now())
		})
		if installErr == nil {
			keep = true
			video = owner.videoTx
		}
		return installErr
	})
	if retired != nil {
		_ = abortRelayChannel(retired)
	}
	if sent {
		video.relayReconnected()
	}
	return sent, err
}

// runMedia runs the per-frame media loop over the relay DataChannel: the Player's frames
// (or silence) → negotiated codec → E2E-SRTP protect → DataChannel, and DataChannel → classify →
// unprotect → negotiated decoder → the Call's sink. A 1 Hz allocate+ping keepalive holds the
// relay's consent freshness; the relay's binding-requests are answered with
// binding-success. The working recipe is preserved exactly: a consent ping (0x0801) goes
// out with the allocate at t+0, BEFORE any RTP; no STUN binding-requests are ever sent.
//
// Requires live relay validation.
func (e *engine) runMedia(ctx context.Context, callID string, call *Call, callKey []byte, selfLID, peerLID string, rd *relayData, inbound bool) error {
	ctx, cancelMedia := context.WithCancelCause(ctx)
	defer cancelMedia(nil)
	// Bind the codec check and late-signaling cancellation under the same owner lock.
	// Bind codec, packet duration and RTP clock to this media generation.
	e.mu.Lock()
	owner := e.mediaCallLocked(callID, call)
	if owner == nil {
		e.mu.Unlock()
		return fmt.Errorf("meowcaller: call replaced before codec admission")
	}
	group := owner.group
	audioConfig, codecErr := configuredLiveAudio(owner.codec, owner.audioFrameMs, owner.audioBitrate)
	if codecErr == nil {
		owner.mediaCodecFailure = func(codec AudioCodec, frameMs, bitrate int) {
			checkLiveAudioChange(audioConfig, codec, frameMs, bitrate, cancelMedia)
		}
	}
	e.mu.Unlock()
	if codecErr != nil {
		return codecErr
	}
	defer func() {
		e.mu.Lock()
		if e.mediaCallLocked(callID, call) == owner {
			owner.mediaCodecFailure = nil
		}
		e.mu.Unlock()
	}()
	log := e.c.log.With().Str("call_id", callID).Logger()
	enc, closeEncoder, err := newLiveAudioEncoder(audioConfig, log)
	if err != nil {
		return err
	}
	// Until the sender starts, startup owns the encoder. Once started, the
	// sender closes it itself; a caller-provided AudioSource may block.
	encoderOwnedBySender := false
	defer func() {
		if !encoderOwnedBySender {
			closeEncoder()
		}
	}()
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	selfParticipantID := rtp.FormatE2ESrtpParticipantID(selfLID)
	ssrc, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, 0, log)
	if err != nil {
		return err
	}
	videoSelfSsrc, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, rtp.VideoSlotWord, log)
	if err != nil {
		return err
	}
	appDataSelfSsrc, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, rtp.AppDataSlotWord, log)
	if err != nil {
		return err
	}
	hbhFECTXSSRC, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, rtp.HBHFECTXSlotWord, log)
	if err != nil {
		return err
	}
	hbhFECRXSSRC, err := rtp.DeriveWasmParticipantSsrc(callID, selfParticipantID, rtp.HBHFECRXSlotWord, log)
	if err != nil {
		return err
	}
	streamSsrcs, err := rtp.DeriveWasmRelayStreamSsrcs(callID, selfParticipantID, log)
	if err != nil {
		return err
	}
	streamSsrcs, err = prepareWasmRelayStreamSSRCs(streamSsrcs, appDataSelfSsrc, rand.Reader)
	if err != nil {
		return err
	}
	setup, err := e.connectAndAllocate(ctx, rd, streamSsrcs, inbound, group)
	if err != nil {
		return err
	}
	ch, allocate := newRelayLink(setup.channel, setup.endpoint), setup.allocation
	stopRelay := sync.OnceFunc(func() {
		cancelMedia(nil)
		_ = ch.Close()
	})
	defer stopRelay()
	relayNudge := make(chan struct{}, 1)
	e.mu.Lock()
	if current := e.mediaCallLocked(callID, call); current != owner {
		e.mu.Unlock()
		return fmt.Errorf("meowcaller: call replaced before relay registration")
	}
	owner.relayNudge = relayNudge
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		if e.mediaCallLocked(callID, call) == owner && owner.relayNudge == relayNudge {
			owner.relayNudge = nil
		}
		e.mu.Unlock()
	}()
	allocateState := newGroupRelayAllocateStateWithHBHFEC(
		allocate,
		rd.relayKeyASCII,
		[2]uint32{hbhFECTXSSRC, hbhFECRXSSRC},
	)

	allocationStarted := time.Now()
	var consent relayConsentTransactions
	// Send a consent ping (0x0801) immediately, together with the allocate and BEFORE any
	// RTP. The relay won't forward the peer's media until consent (ping → pong) is
	// established; RTP sent before the first ping is dropped and the relay never bridges.
	if setup.pingTx != nil {
		consent.remember(*setup.pingTx, ch.generation(), time.Now())
	} else {
		var ptx [12]byte
		if _, err := rand.Read(ptx[:]); err != nil {
			return fmt.Errorf("generate relay consent transaction ID: %w", err)
		}
		generation := ch.generation()
		consent.remember(ptx, generation, time.Now())
		initPing := stun.BuildWhatsappPing(ptx, log)
		if _, err := ch.sendForGeneration(initPing[:], generation); err != nil {
			return fmt.Errorf("initial relay consent ping: %w", err)
		}
		e.c.diag.Emit("stun", map[string]any{
			"event": "consent_ping_sent", "tx_id_hex": hex.EncodeToString(ptx[:]),
			"ping_hex": hex.EncodeToString(initPing[:]),
		})
	}

	log.Info().
		Str("self_lid", selfLID).
		Str("peer_lid", peerLID).
		Str("ssrc", fmt.Sprintf("0x%08x", ssrc)).
		Str("video_ssrc", fmt.Sprintf("0x%08x", videoSelfSsrc)).
		Str("app_data_ssrc", fmt.Sprintf("0x%08x", appDataSelfSsrc)).
		Msg("media session")
	e.c.diag.Emit("ssrc", map[string]any{
		"call_id": callID, "ssrc": ssrc, "video_ssrc": videoSelfSsrc, "app_data_ssrc": appDataSelfSsrc,
		"stream_ssrcs": streamSsrcs, "self_lid": selfLID,
		"participant_id": selfParticipantID,
	})

	e.mu.Lock()
	m := e.mediaCallLocked(callID, call)
	if m == nil {
		e.mu.Unlock()
		return fmt.Errorf("meowcaller: call replaced during media startup")
	}
	audioReceivers := (*participantReceiveRegistry)(nil)
	var groupMode atomic.Bool
	if m != nil {
		audioReceivers = m.groupReceivers
		groupMode.Store(m.group)
	}
	e.mu.Unlock()
	if audioReceivers == nil {
		audioReceivers, err = newParticipantReceiveRegistry(
			callID,
			callKey,
			selfLID,
			peerLID,
			func() participantAudioDecoder {
				return newLiveParticipantDecoder(audioConfig, log)
			},
			WithLogger(log),
		)
		if err != nil {
			return err
		}
		unpublishedReceivers := audioReceivers
		defer func() {
			if unpublishedReceivers != nil {
				unpublishedReceivers.clear()
			}
		}()
		if groupMode.Load() {
			installed := false
			for attempt := 0; attempt < groupRegistryInstallMaxAttempts; attempt++ {
				if err = ctx.Err(); err != nil {
					return err
				}
				e.mu.Lock()
				current := e.mediaCallLocked(callID, call)
				if current == nil || !current.group || current.groupUpdate == nil ||
					!current.hasGroupEpoch || len(current.groupRawEpoch) != 32 {
					e.mu.Unlock()
					return fmt.Errorf("meowcaller: group media prerequisites changed during startup")
				}
				snapshot := current.groupUpdate
				update := cloneGroupCallUpdate(*snapshot)
				rawEpoch := append([]byte(nil), current.groupRawEpoch...)
				transactionID := current.groupEpochTxID
				e.mu.Unlock()

				err = audioReceivers.ApplyAuthorizedGroupUpdate(update, transactionID, rawEpoch)
				clear(rawEpoch)
				if err != nil {
					return fmt.Errorf("initialize group participant media: %w", err)
				}

				e.mu.Lock()
				current = e.mediaCallLocked(callID, call)
				if current == nil || !current.group {
					e.mu.Unlock()
					return fmt.Errorf("meowcaller: group call ended during media startup")
				}
				if current.groupReceivers != nil {
					discarded := audioReceivers
					audioReceivers = current.groupReceivers
					e.mu.Unlock()
					discarded.clear()
					unpublishedReceivers = nil
					installed = true
					break
				}
				if current.groupUpdate == snapshot && current.groupEpochTxID == transactionID {
					current.groupReceivers = audioReceivers
					e.mu.Unlock()
					unpublishedReceivers = nil
					installed = true
					break
				}
				e.mu.Unlock()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(groupRegistryInstallBackoff):
				}
			}
			if !installed {
				return fmt.Errorf(
					"meowcaller: group media roster changed during %d startup attempts",
					groupRegistryInstallMaxAttempts,
				)
			}
		} else {
			e.mu.Lock()
			current := e.mediaCallLocked(callID, call)
			if current == nil {
				e.mu.Unlock()
				return fmt.Errorf("meowcaller: direct call ended during media startup")
			}
			if current.groupReceivers == nil {
				current.groupReceivers = audioReceivers
				e.mu.Unlock()
			} else {
				discarded := audioReceivers
				audioReceivers = current.groupReceivers
				e.mu.Unlock()
				discarded.clear()
			}
			unpublishedReceivers = nil
		}
	}
	// Only the selected/published registry may fence this call. Unpublished
	// startup candidates can be discarded without invalidating a live registry.
	audioMixer := newParticipantAudioMixer()
	audioReceivers.setMediaEpochObserver(func(epoch ParticipantMediaEpoch, scope groupAudioScope) {
		audioMixer.ReconcileScope(scope)
		call.recordParticipantMediaEpoch(epoch)
	})
	audioPlayout := newAudioPlayoutTransition(audioConfig.clockRate() / SampleRate)
	defer func() {
		// Stop background media I/O before flushing direct playout. A mixed
		// worker that already owns the buffer is responsible for its drain.
		cancelMedia(nil)
		if pending := audioPlayout.takeForFlush(); pending != nil {
			_, sink := callPlayerSink(call)
			_ = pending.Flush(sink)
		}
	}()
	var audioSinkFramer participantAudioSinkFramer
	runMixedPlayout := func() {
		pending := audioPlayout.takeForMixing(ctx)
		if pending == nil || ctx.Err() != nil {
			return
		}
		_, sink := callPlayerSink(call)
		if err := drainAudioPlayoutForMixing(ctx, pending, sink); err != nil && ctx.Err() == nil {
			log.Warn().Err(err).Msg("failed to drain direct audio before group playout")
		}
		if ctx.Err() != nil {
			return
		}
		ticker := time.NewTicker(time.Duration(participantAudioMixChunkSamples) * time.Second / SampleRate)
		defer ticker.Stop()
		playoutStarted := false
		var writeFailures uint64
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			if ctx.Err() != nil {
				return
			}
			_, sink := callPlayerSink(call)
			if sink == nil {
				audioSinkFramer.pending = audioSinkFramer.pending[:0]
				continue
			}
			chunk, scope, _ := audioMixer.MixChunk()
			frame, ok := audioSinkFramer.Push(scope, chunk)
			if !ok || !audioMixer.Current(scope) {
				continue
			}
			var writeErr error
			if guarded, ok := sink.(GroupPlayoutSink); ok {
				writeErr = guarded.WriteGroupPCM(frame, func() bool { return audioMixer.Current(scope) })
			} else {
				writeErr = sink.WriteFrame(frame)
			}
			if writeErr != nil {
				if writeFailures++; writeFailures == 1 {
					log.Warn().Err(writeErr).Msg("failed to write mixed WhatsApp audio")
				}
				continue
			}
			if !playoutStarted {
				playoutStarted = true
				log.Info().
					Int("prefill_ms", participantAudioMixerPrefillSamples*1000/SampleRate).
					Int("chunk_ms", participantAudioMixChunkSamples*1000/SampleRate).
					Msg("started participant-mixed inbound audio playout")
			}
		}
	}
	txPipe, err := NewMediaPipeline(callKey, selfLID, peerLID, ssrc, audioConfig.ticksPerPacket(), WithLogger(log))
	if err != nil {
		return err
	}
	if err = audioReceivers.attachSendPipeline(txPipe); err != nil {
		return fmt.Errorf("attach audio RTP sender: %w", err)
	}
	audioRtcp, err := newMediaSrtcpSender(callKey, selfLID, ssrc, false)
	if err != nil {
		return err
	}
	if err = audioReceivers.attachSRTCPSender(audioRtcp); err != nil {
		return fmt.Errorf("attach audio SRTCP sender: %w", err)
	}
	// The derived E2E-SRTP keys live inside MediaPipeline; record the derivation INPUTS
	// (callKey + participant-ID info strings) so a reference can re-derive and compare.
	e.c.diag.Emit("srtp", map[string]any{
		"event": "media_keys_input", "call_id": callID, "ssrc": ssrc,
		"self_participant_id": selfParticipantID,
		"peer_participant_id": rtp.FormatE2ESrtpParticipantID(peerLID),
		"call_key_bytes":      len(callKey),
	})
	e.c.diag.Emit("meta", map[string]any{
		"event": "media_start", "call_id": callID, "self_lid": selfLID,
		"peer_lid": peerLID, "ssrc": ssrc,
	})

	// Observe actual responses independently of packet arrival. The direct-call
	// allocation is fixed; group subscriptions may replace their transaction.
	var allocationWatch relayAllocationWatch
	runAllocationWatch := func() {
		runRelayAllocationWatch(ctx, allocationStarted, func(after time.Duration) {
			status := allocationWatch.status()
			if status == relayAllocationAcknowledged || status == relayAllocationRejected || (group && status != relayAllocationSilent) {
				return
			}
			log.Warn().Dur("after", after).Str("allocation_status", status).Msg("relay allocation not acknowledged")
			e.c.diag.Emit("stun", map[string]any{"event": "allocation_watchdog", "status": status, "elapsed_ms": after.Milliseconds()})
		})
	}

	// Both initial setup and later refresh use the same immutable snapshot and
	// endpoint selection. No engine ownership lock is held during network I/O.
	refreshGroupAllocation := func(update *groupCallUpdate) (bool, error) {
		if update == nil || update.Relay == nil {
			return false, fmt.Errorf("meowcaller: missing authoritative group relay snapshot")
		}
		pids := connectedRemoteParticipantPIDs(*update, audioReceivers.selfID)
		if !allocateState.needsUpdate(update.Relay.TransactionID, update.TransactionID, pids) {
			return false, nil
		}
		e.mu.Lock()
		owner := e.mediaCallLocked(callID, call)
		valid := owner != nil && owner.group
		current := valid && owner.groupUpdate == update
		e.mu.Unlock()
		if !valid || ctx.Err() != nil {
			return false, fmt.Errorf("meowcaller: group relay refresh owner ended")
		}
		if !current {
			return false, errGroupRelaySnapshotSuperseded
		}
		endpoint := ch.Endpoint()
		target, err := groupRelayMigrationTarget(endpoint, update.Relay, inbound)
		if err != nil {
			return false, err
		}
		if target != nil {
			return e.migrateGroupRelay(ctx, callID, call, ch, target, update, allocateState, streamSsrcs, appDataSelfSsrc, pids, &consent, inbound)
		}
		var relayTx [12]byte
		if _, err := rand.Read(relayTx[:]); err != nil {
			return false, err
		}
		return allocateState.ApplyWithSubscriptions(endpoint, update.Relay, update.TransactionID, streamSsrcs, appDataSelfSsrc, pids, relayTx, func(packet []byte) error {
			e.mu.Lock()
			owner := e.mediaCallLocked(callID, call)
			valid := owner != nil && owner.group
			current := valid && owner.groupUpdate == update
			e.mu.Unlock()
			if !valid || ctx.Err() != nil {
				return fmt.Errorf("meowcaller: group relay refresh owner ended")
			}
			if !current {
				return errGroupRelaySnapshotSuperseded
			}
			return submitActiveGroupRelayAllocation(ch.Send, packet)
		})
	}

	// Keepalive: re-send the Allocate AND a WhatsApp ping (0x0801) ~1 Hz. This matches the
	// working capture exactly — allocate+ping every second, NO STUN binding-requests at
	// all; the relay answers allocate-success + pong and bridges the peer's media.
	// Binding-requests instead flip the relay into ICE-consent mode and the bridge never
	// forms.
	runRelayKeepalive := func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		var tickCount uint64
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			case <-relayNudge:
			}
			if ctx.Err() != nil {
				return
			}
			var tx [12]byte
			if _, err := rand.Read(tx[:]); err != nil {
				failMediaTask(cancelMedia, "relay consent transaction ID", err)
				return
			}
			ping := stun.BuildWhatsappPing(tx, log)
			allocateSent := false
			e.mu.Lock()
			currentCall := e.mediaCallLocked(callID, call)
			if currentCall == owner && currentCall.group {
				groupMode.Store(true)
			}
			e.mu.Unlock()
			if currentCall != owner {
				cancelMedia(nil)
				return
			}
			if groupMode.Load() {
				// The engine installs immutable snapshots; pointer identity also
				// detects a same-transaction roster completion during setup.
				e.mu.Lock()
				current := e.mediaCallLocked(callID, call)
				var update *groupCallUpdate
				if current != nil {
					update = current.groupUpdate
				}
				e.mu.Unlock()
				if update != nil && update.Relay != nil {
					var refreshErr error
					allocateSent, refreshErr = refreshGroupAllocation(update)
					if refreshErr != nil {
						if errors.Is(refreshErr, errGroupRelayActiveSubmission) {
							failMediaTask(cancelMedia, "group relay allocation refresh", refreshErr)
							return
						}
						log.Warn().Err(refreshErr).Str("call_id", callID).Msg("failed to refresh group relay allocation")
					}
				}
				if ctx.Err() != nil {
					return
				}
				activeParticipantIDs, audioScope := audioReceivers.activeParticipantAudioSnapshot()
				audioMixer.Retain(audioScope, activeParticipantIDs)
				if shouldStartParticipantMixing(activeParticipantIDs) {
					audioPlayout.requestMixing()
				}
			}
			if !allocateSent {
				if err := allocateState.SendCurrent(func(packet []byte) error {
					_, sendErr := sendMediaTaskPacket(ctx, cancelMedia, "relay allocation keepalive", ch.Send, packet)
					return sendErr
				}); err != nil {
					return
				}
			}
			if ctx.Err() != nil {
				return
			}
			generation := ch.generation()
			consent.remember(tx, generation, time.Now())
			if _, err := sendMediaTaskPacket(ctx, cancelMedia, "relay consent keepalive", func(packet []byte) (int, error) {
				return ch.sendForGeneration(packet, generation)
			}, ping[:]); err != nil {
				return
			}
			tickCount++
			e.c.diag.Emit("stun", map[string]any{
				"event": "keepalive", "tick": tickCount,
				"tx_id_hex": hex.EncodeToString(tx[:]), "ping_hex": hex.EncodeToString(ping[:]),
			})
		}
	}

	// Send loop: frame-paced from connect, NOT gated on the Player. WhatsApp starts media
	// on relay connection and the relay learns our SSRC from our FIRST RTP — it won't
	// bridge the peer's media until it sees our stream. So we send silence frames until the
	// Player has real audio (nextFrame() == nil means send silence).
	frameInterval := time.Duration(audioConfig.frameSamples) * time.Second / SampleRate
	runAudioSender := func() {
		defer closeEncoder()
		var pcm outboundAudioPCM
		snapshot := func() audioSendGeneration {
			player, _ := callPlayerSink(call)
			var mute microphoneSnapshot
			if call != nil {
				mute = call.localMute.snapshot()
			}
			return audioSendGeneration{player: opusGeneration(player), mute: mute}
		}
		ticker := time.NewTicker(frameInterval)
		defer ticker.Stop()
		var txCount uint64
		var encodeFailures audioEncodeFailures
		encoderTask, failureLimit := "MLow encoder", maxConsecutiveMlowEncodeFailures
		if audioConfig.codec == AudioCodecOpus {
			encoderTask, failureLimit = "Opus encoder", 1
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			if ctx.Err() != nil {
				return
			}
			frame, generation := pcm.next(audioConfig.frameSamples, audioConfig.codec == AudioCodecOpus, snapshot)
			if ctx.Err() != nil {
				return
			}
			payload, err := enc.Encode(frame)
			if encodeFailures.observe(cancelMedia, encoderTask, failureLimit, err) {
				return
			}
			if err != nil {
				log.Warn().Err(err).Str("codec", audioConfig.codec.String()).Int("consecutive_failures", encodeFailures.consecutive).Msg("audio encoder rejected frame")
				continue
			}
			packet, err := txPipe.ProtectAudio(payload)
			if err != nil {
				continue
			}
			if snapshot() != generation {
				pcm.invalidate()
				continue // RTP sequence/time already advanced; no stale PCM submission
			}
			if e.c.diag != nil {
				e.c.diag.Emit("media_out", map[string]any{
					"frame": txCount, "frame_samples": len(frame), "pcm_rms": rmsFloat32(frame),
					"payload_len": len(payload), "packet_len": len(packet),
				})
			}
			if _, err := sendMediaTaskPacket(ctx, cancelMedia, "audio RTP sender", ch.sendAudio, packet); err != nil {
				if err == errRelayMediaCongested {
					continue
				}
				return
			}
			if txCount++; txCount == 1 {
				log.Info().Int("bytes", len(packet)).Msg("first RTP sent to relay, outbound media flowing")
				e.c.diag.Emit("meta", map[string]any{"event": "first_rtp_sent", "call_id": callID, "bytes": len(packet)})
				go e.markMediaFlowing(callID, call)
			}
		}
	}

	// Receive: DataChannel → classify. RTP → unprotect → decode → sink. A non-RTP STUN
	// binding request gets a binding-success reply (ICE consent freshness, RFC 7675);
	// without it the relay drops the binding and the peer's call fails.
	// Video receive uses participant-scoped WARP pipelines keyed on each video SSRC.
	//
	// Live video RTP validation remains pending. This path assumes shared audio
	// E2E keys and WARP framing, and relay forwarding of the video SSRC.
	rekeyPeer := func(answeringPeer string) error {
		return audioReceivers.RekeyFallback(answeringPeer)
	}
	owner.peerRekeyMu.Lock()
	e.mu.Lock()
	if e.mediaCallLocked(callID, call) != owner {
		e.mu.Unlock()
		owner.peerRekeyMu.Unlock()
		return fmt.Errorf("meowcaller: call ended before media rekey registration")
	}
	owner.rekeyPeer = rekeyPeer
	owner.peerMediaFailure = cancelMedia
	owner.appliedPeerLID = peerLID
	e.mu.Unlock()
	owner.peerRekeyMu.Unlock()
	defer func() {
		owner.peerRekeyMu.Lock()
		e.mu.Lock()
		owner.rekeyPeer = nil
		owner.peerMediaFailure = nil
		owner.appliedPeerLID = ""
		owner.peerMediaRetired = true
		e.mu.Unlock()
		owner.peerRekeyMu.Unlock()
	}()
	currentPeer, err := e.reconcilePeerMedia(callID, owner, nil)
	if err != nil {
		return fmt.Errorf("rekey media to current peer: %w", err)
	}
	if currentPeer != "" {
		peerLID = currentPeer
	}
	videoReceiveStates := make(map[*participantAudioReceiver]*videoReceiveState)
	appDataReceivers := make(map[*participantAudioReceiver]*appDataReceiver)
	videoFeedback := newVideoFeedbackQueue()
	var rosterGeneration uint64
	hasRosterGeneration := false
	var videoWirePacket, videoWireFrame uint64
	videoRelayGeneration := ch.generation()

	// Video send: a second WARP pipeline on our video SSRC, registered on the call so
	// Call.SendVideoFrame can push encoded H.264 to the relay. Cleared when the loop exits.
	txVideoPipe, err := NewMediaPipeline(callKey, selfLID, peerLID, videoSelfSsrc, FrameSamples, WithLogger(log))
	if err != nil {
		return err
	}
	if err = audioReceivers.attachSendPipeline(txVideoPipe); err != nil {
		return fmt.Errorf("attach video RTP sender: %w", err)
	}
	videoRtcp, err := newMediaSrtcpSender(callKey, selfLID, videoSelfSsrc, true)
	if err != nil {
		return err
	}
	if err = audioReceivers.attachSRTCPSender(videoRtcp); err != nil {
		return fmt.Errorf("attach video SRTCP sender: %w", err)
	}
	vsender := &videoSender{
		pipe: txVideoPipe, stream: rtp.NewVideoRtpStream(videoSelfSsrc, defaultVideoRtpStepSamples),
		ch: ch, ssrc: videoSelfSsrc, callID: callID, keyframeRequired: true,
		log: log, diag: e.c.diag,
		mediaContext: ctx, cancelMedia: cancelMedia,
	}
	keyframeRequests := newMediaKeyframeRequests()
	if call != nil {
		vsender.requestIDR = func() { keyframeRequests.request(ctx) }
	}
	txAppDataPipe, err := NewMediaPipeline(callKey, selfLID, peerLID, appDataSelfSsrc, FrameSamples, WithLogger(log))
	if err != nil {
		return err
	}
	if err = audioReceivers.attachSendPipeline(txAppDataPipe); err != nil {
		return fmt.Errorf("attach app-data RTP sender: %w", err)
	}
	appSender := newAppDataSender(txAppDataPipe, appDataSelfSsrc, func(packet []byte) (int, error) {
		if header, ok := rtp.ParseRtpHeader(packet); ok {
			e.c.diag.Emit("app_data", map[string]any{
				"event": "out", "ssrc": header.Ssrc, "seq": header.SequenceNumber,
				"ts": header.Timestamp, "pt": header.PayloadType, "bytes": len(packet),
			})
		}
		return sendMediaTaskPacket(ctx, cancelMedia, "app-data RTP sender", ch.Send, packet)
	})
	// The senders are private until the final startup snapshot is reconciled.
	// Cleanup also covers failures before publication.
	defer func() {
		// Interrupt blocked sender I/O and withdraw only our own senders before
		// waiting for either sender lock. Close the link even if startup
		// exited before the background-task join defer was registered.
		stopRelay()
		e.mu.Lock()
		e.withdrawMediaSendersLocked(callID, owner, vsender, appSender)
		e.mu.Unlock()
		appSender.close()
		vsender.mu.Lock()
		vsender.ch = nil
		vsender.mu.Unlock()
	}()

	var controlEvidence relayControlEvidence
	var allocationRejected bool
	maybeMarkControlReady := func(packetGeneration uint64) {
		if call == nil || ch.generation() != packetGeneration {
			return
		}
		transaction, ok := allocateState.currentTransaction()
		if ok && controlEvidence.ready(packetGeneration, transaction) && ch.generation() == packetGeneration {
			// RelayReady remains a one-shot admission latch, not a promise that
			// the generation observed here stays current after this check.
			call.markRelayReady()
		}
	}
	var audioReception rtp.RtcpReceptionStatsSet
	var videoReception rtp.RtcpReceptionStatsSet
	// Publish under the same owner lock as the final snapshot check. For a
	// direct call there is no group allocation to reconcile; a promotion to
	// group before publication must follow the group startup path instead.
	err = reconcileInitialGroupAllocation(ctx, func() (bool, error) {
		e.mu.Lock()
		current := e.mediaCallLocked(callID, call)
		if current != owner {
			e.mu.Unlock()
			return false, fmt.Errorf("meowcaller: call ended during relay startup")
		}
		if !current.group {
			err := e.publishMediaSendersLocked(ctx, callID, owner, nil, vsender, appSender)
			e.mu.Unlock()
			return err == nil, err
		}
		groupMode.Store(true)
		update := current.groupUpdate
		e.mu.Unlock()
		if update == nil || update.Relay == nil {
			return false, fmt.Errorf("meowcaller: group media started without an authoritative relay snapshot")
		}
		if _, err := refreshGroupAllocation(update); err != nil {
			return false, err
		}
		// A successful send commits its exact snapshot even if a newer
		// update arrived during I/O. Reconcile the newer snapshot before
		// exposing the senders instead of treating it as a failed send.
		e.mu.Lock()
		err := e.publishMediaSendersLocked(ctx, callID, owner, update, vsender, appSender)
		e.mu.Unlock()
		return err == nil, err
	})
	if err != nil {
		return fmt.Errorf("reconcile initial relay and publish media senders: %w", err)
	}
	// A bootstrap replacement had no published sender to notify. Preserve the
	// existing fresh-IDR request after publication, outside the owner lock.
	if ch.generation() != 0 {
		vsender.relayReconnected()
	}
	if groupMode.Load() {
		audioReception.Retain(audioReceivers.ActiveAudioSSRCs())
		videoReception.Retain(audioReceivers.ActiveVideoSSRCs())
		activeParticipantIDs, audioScope := audioReceivers.activeParticipantAudioSnapshot()
		audioMixer.Retain(audioScope, activeParticipantIDs)
		if shouldStartParticipantMixing(activeParticipantIDs) {
			audioPlayout.requestMixing()
		}
	}

	// Do not start background media I/O until all fallible startup steps,
	// including the authoritative group allocation and sender registration,
	// have completed. A failed startup must not leak partially started tasks.
	if err := relayContextError(ctx); err != nil {
		return err
	}
	// Join the internal watchdog and report sender before releasing media
	// resources. Do not join arbitrary AudioSource/AudioSink callbacks: the
	// public interfaces allow blocking implementations.
	var internalTasks sync.WaitGroup
	defer func() {
		cancelMedia(nil)
		stopRelay() // release protocol writers before waiting for their exit
		internalTasks.Wait()
	}()
	startInternalTask := func(run func()) {
		internalTasks.Add(1)
		go func() {
			defer internalTasks.Done()
			run()
		}()
	}
	// Application callbacks are not joined; a blocked keyframe listener must
	// not stall relay migration, feedback reception or media shutdown.
	if call != nil {
		go keyframeRequests.run(ctx, call.requestVideoKeyframe)
	}
	go runMixedPlayout()
	startInternalTask(runAllocationWatch)
	startInternalTask(func() {
		videoFeedback.run(ctx, func(scope videoFeedbackScope) error {
			err := e.sendVideoFeedback(ctx, call, owner, audioReceivers, ch, videoRtcp, scope)
			if err != nil && !errors.Is(err, errVideoFeedbackRetired) && !errors.Is(err, errRelayGenerationChanged) {
				log.Debug().Err(err).Uint32("ssrc", scope.ssrc).Msg("video keyframe feedback not queued")
			}
			return err
		})
	})
	go runRelayKeepalive()
	encoderOwnedBySender = true
	go runAudioSender()

	// WhatsApp associates the RTP streams with an SRTCP session. Periodic compound
	// SR+SDES packets are required for the caller's video to start flowing to the
	// answerer, and give the peer a target for PLI/FIR recovery feedback.
	startInternalTask(func() {
		ticker := time.NewTicker(1500 * time.Millisecond)
		defer ticker.Stop()
		var sent uint64
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				if ctx.Err() != nil {
					return
				}
				nowMs := uint64(now.UnixMilli())
				e.mu.Lock()
				current := e.mediaCallLocked(callID, call)
				if current == owner && current.group {
					groupMode.Store(true)
				}
				e.mu.Unlock()
				if current != owner {
					cancelMedia(nil)
					return
				}
				if groupMode.Load() {
					audioReception.Retain(audioReceivers.ActiveAudioSSRCs())
					videoReception.Retain(audioReceivers.ActiveVideoSSRCs())
				}
				audioReports := audioReception.Reports(nowMs)
				audioStats := txPipe.SenderStats()
				_, err := sendMediaSrtcpReceptionReports(
					audioRtcp,
					audioStats,
					nowMs,
					audioReports,
					groupMode.Load() && audioReceivers.HasCommittedGroupUpdate(),
					func(packet []byte) error {
						_, sendErr := sendMediaTaskPacket(ctx, cancelMedia, "audio SRTCP sender", ch.Send, packet)
						return sendErr
					},
				)
				if err != nil {
					failMediaTask(cancelMedia, "audio SRTCP sender", err)
					return
				}
				videoStats := txVideoPipe.SenderStats()
				if videoStats.PacketsSent > 0 {
					videoReports := videoReception.Reports(nowMs)
					_, err = sendMediaSrtcpReceptionReports(
						videoRtcp,
						videoStats,
						nowMs,
						videoReports,
						groupMode.Load() && audioReceivers.HasCommittedGroupUpdate(),
						func(packet []byte) error {
							_, sendErr := sendMediaTaskPacket(ctx, cancelMedia, "video SRTCP sender", ch.Send, packet)
							return sendErr
						},
					)
					if err != nil {
						failMediaTask(cancelMedia, "video SRTCP sender", err)
						return
					}
				}
				sent++
				if sent == 1 {
					log.Info().Msg("started periodic SRTCP sender reports")
				}
				e.c.diag.Emit("rtcp", map[string]any{
					"event": "sender_reports", "tick": sent,
					"audio_packets": audioStats.PacketsSent,
					"video_packets": videoStats.PacketsSent,
				})
			}
		}
	})

	buf := make([]byte, relayMessageBufferSize)
	var rtpIn, rtpSeen, unprotectFail, rtpInspect, vidIn, appDataIn, appDataUnprotectFail, videoUnprotectFail, videoFrameIn, videoSinkMissing, rtcpIn, rtcpAuthFail, groupForwardingInvalid uint64
	for {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		var n int
		var packetGeneration uint64
		var err error
		if len(setup.firstPackets) != 0 {
			packet := setup.firstPackets[0]
			if len(packet) > len(buf) {
				return errors.New("buffered relay message exceeds receive limit")
			}
			n = copy(buf, packet)
			setup.firstPackets[0] = nil
			setup.firstPackets = setup.firstPackets[1:]
		} else {
			n, packetGeneration, err = ch.recvGeneration(buf)
		}
		if err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			// On ErrShortBuffer, Pion has not consumed the message. Close the
			// incompatible transport rather than retrying the same read forever.
			return fmt.Errorf("relay recv: %w", err)
		}
		if n < 0 || n > len(buf) {
			return fmt.Errorf("invalid relay message length %d", n)
		}
		if n == 0 {
			continue
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if packetGeneration != ch.generation() {
			continue
		}
		if controlEvidence.generation != packetGeneration {
			controlEvidence.observeGeneration(packetGeneration)
			allocationRejected = false
		}
		if gen := packetGeneration; gen != videoRelayGeneration {
			for receiver, state := range videoReceiveStates {
				videoFeedback.retire(state.feedback)
				videoReceiveStates[receiver] = state.nextRelayGeneration()
			}
			videoRelayGeneration = gen
		}
		currentRosterGeneration, activeReceivers := audioReceivers.ActiveReceiverSnapshot(rosterGeneration, hasRosterGeneration)
		if activeReceivers != nil {
			for receiver, state := range videoReceiveStates {
				if _, active := activeReceivers[receiver]; active {
					continue
				}
				state.assembler = rtp.H264AccessUnitAssembler{}
				state.reorder = rtp.VideoReorder{}
				videoFeedback.retire(state.feedback)
				delete(videoReceiveStates, receiver)
			}
			for receiver := range appDataReceivers {
				if _, active := activeReceivers[receiver]; !active {
					delete(appDataReceivers, receiver)
				}
			}
			rosterGeneration = currentRosterGeneration
			hasRosterGeneration = true
		}
		allocationWatch.received.Store(true)
		rawPkt := buf[:n]
		pkt, groupWrapped, groupValid := relay.UnwrapGroupForwardingPacket(rawPkt)
		if !groupValid {
			if groupForwardingInvalid++; groupForwardingInvalid == 1 {
				log.Warn().Int("packet_bytes", n).Msg("invalid group-forwarding relay packet")
			}
			continue
		}
		packetKind := relay.ClassifyRelayPacket(pkt)
		isRTP := packetKind == relay.RelayPacketRtp
		e.c.diag.Emit("relay", map[string]any{
			"event": "packet_in", "bytes": n, "is_rtp": isRTP,
			"group_wrapped": groupWrapped, "group_header_bytes": n - len(pkt),
		})
		switch packetKind {
		case relay.RelayPacketRtcp:
			senderSsrc, ok := rtp.ParseRtcpSenderSsrc(pkt)
			if !ok {
				continue
			}
			plain, index, ok := audioReceivers.UnprotectSRTCP(senderSsrc, pkt)
			if !ok {
				if rtcpAuthFail++; rtcpAuthFail == 1 {
					log.Warn().Uint32("ssrc", senderSsrc).Msg("peer SRTCP failed authentication")
				}
				e.c.diag.Emit("rtcp", map[string]any{
					"event": "auth_failed", "ssrc": senderSsrc, "bytes": n,
				})
				continue
			}
			if call != nil {
				call.markRelayReady()
			}
			if rtcpIn++; rtcpIn == 1 {
				log.Info().Uint32("ssrc", senderSsrc).Uint32("index", index).Msg("first authenticated peer SRTCP received")
			}
			keyframe := rtp.RtcpRequestsKeyframe(plain, videoSelfSsrc)
			if keyframe {
				vsender.peerRequestedKeyframe()
				log.Debug().Uint32("video_ssrc", videoSelfSsrc).Msg("peer requested a video keyframe")
			}
			if reportSsrc, ntpSeconds, ntpFraction, ok := rtp.ParseSenderReportTiming(plain); ok {
				nowMs := uint64(time.Now().UnixMilli())
				audioReception.ObserveSenderReport(reportSsrc, ntpSeconds, ntpFraction, nowMs)
				videoReception.ObserveSenderReport(reportSsrc, ntpSeconds, ntpFraction, nowMs)
			}
			e.c.diag.Emit("rtcp", map[string]any{
				"event": "in", "ssrc": senderSsrc, "index": index,
				"plain_bytes": len(plain), "requests_keyframe": keyframe,
			})
			continue
		case relay.RelayPacketStun:
			mt, isStun := stun.StunMessageType(pkt)
			if !isStun {
				continue
			}
			switch mt {
			case stun.MsgAllocateSuccess, stun.MsgAllocateError:
				if allocateState.matchesResponse(pkt) {
					// An acknowledgement is not evidence of peer media readiness.
					e.c.diag.Emit("stun", map[string]any{"event": "allocation_response", "success": mt == stun.MsgAllocateSuccess})
					if mt == stun.MsgAllocateSuccess {
						allocationWatch.acknowledged.Store(true)
					} else {
						allocationWatch.rejected.Store(true)
					}
					if mt == stun.MsgAllocateSuccess {
						if tx, ok := stun.StunTransactionID(pkt); ok && len(tx) == 12 {
							if controlEvidence.acknowledgeAllocation([12]byte(tx)) {
								log.Info().Msg("relay allocation acknowledged")
							}
							maybeMarkControlReady(packetGeneration)
						}
					} else if mt == stun.MsgAllocateError {
						code, hasCode := stun.ParseStunErrorCode(pkt, log)
						if !allocationRejected {
							event := log.Warn()
							if hasCode {
								event = event.Uint16("stun_error_code", code)
							}
							event.Msg("relay rejected allocation")
							allocationRejected = true
						}
						// Preflight can hand off on an early binding request or media.
						// Do not leave a direct call connecting if the matching
						// allocation is explicitly rejected afterwards.
						if err := initialRelayRejection(groupMode.Load(), controlEvidence.allocationConfirmed, code, hasCode); err != nil {
							return err
						}
					}
				}
			case stun.MsgWhatsappPong:
				tx, ok := stun.StunTransactionID(pkt)
				if ok && consent.consume([12]byte(tx), packetGeneration, time.Now()) {
					e.c.diag.Emit("stun", map[string]any{"event": "consent_pong_matched"})
					if controlEvidence.acknowledgeConsent() {
						log.Info().Msg("relay consent acknowledged")
					}
					maybeMarkControlReady(packetGeneration)
				}
			case stun.MsgBindingRequest:
				resp, answered, err := allocateState.SendBindingSuccess(pkt, func(packet []byte) error {
					_, sendErr := ch.sendForGeneration(packet, packetGeneration)
					return sendErr
				})
				if err == errRelayGenerationChanged {
					continue
				}
				if err != nil {
					return fmt.Errorf("relay send binding-success: %w", err)
				}
				if answered {
					e.c.diag.Emit("stun", map[string]any{
						"event": "binding_request_answered", "response_bytes": len(resp),
					})
				}
			}
			continue
		case relay.RelayPacketOther:
			continue
		}
		if rtpSeen++; rtpSeen == 1 {
			log.Info().Int("bytes", n).Msg("first RTP-classified packet from relay, relay is bridging the peer's media")
		}
		vh, vok := rtp.ParseRtpHeader(pkt)
		if vok {
			if rtpInspect < 20 || vh.PayloadType == rtp.RtpPayloadTypeH264 || vh.PayloadType == rtp.RtpPayloadTypeAppData {
				log.Debug().
					Uint8("payload_type", vh.PayloadType).
					Uint32("ssrc", vh.Ssrc).
					Uint16("seq", vh.SequenceNumber).
					Uint32("timestamp", vh.Timestamp).
					Bool("marker", vh.Marker).
					Int("bytes", n).
					Msg("relay RTP packet summary")
			}
			rtpInspect++
		}
		if !vok {
			continue
		}
		kind := classifyMediaPayload(vh)
		if kind == mediaPayloadAppData {
			media, ok := audioReceivers.UnprotectAppData(pkt)
			if !ok {
				if appDataUnprotectFail++; appDataUnprotectFail == 1 {
					log.Warn().Uint32("ssrc", vh.Ssrc).Uint16("seq", vh.SequenceNumber).Msg("app-data RTP arrived but failed to unprotect")
				}
				e.c.diag.Emit("app_data", map[string]any{"event": "unprotect_failed", "ssrc": vh.Ssrc, "seq": vh.SequenceNumber})
				continue
			}
			receiver := appDataReceivers[media.receiver]
			if receiver == nil {
				receiver = &appDataReceiver{}
				appDataReceivers[media.receiver] = receiver
			}
			handled, err := handleGroupAppDataReaction(call, receiver, media)
			if err != nil {
				log.Warn().Err(err).Uint32("ssrc", media.Header.Ssrc).Uint16("seq", media.Header.SequenceNumber).Msg("invalid RTC app-data payload")
				e.c.diag.Emit("app_data", map[string]any{
					"event": "decode_failed", "ssrc": media.Header.Ssrc, "seq": media.Header.SequenceNumber,
					"error": err.Error(),
				})
				continue
			}
			e.c.diag.Emit("app_data", map[string]any{
				"event": "in", "ssrc": media.Header.Ssrc, "seq": media.Header.SequenceNumber,
				"ts": media.Header.Timestamp, "handled": handled,
				"participant_id": media.ParticipantID,
			})
			if handled {
				if appDataIn++; appDataIn == 1 {
					log.Info().Uint32("ssrc", media.Header.Ssrc).Msg("first RTC call reaction received")
				}
			}
			continue
		}
		// Demux H.264 (PT 97) to video and emit Annex-B access units on the marker bit.
		// Source of truth: https://github.com/JotaDev66/WaCalls/blob/2d6a1f666426049a89ef9541414e771acdcf8a16/internal/voip/call/callmanager_video.go#L86-L126
		if kind == mediaPayloadVideo {
			media, vunok := audioReceivers.UnprotectVideo(pkt)
			if !vunok {
				if videoUnprotectFail++; videoUnprotectFail == 1 {
					log.Warn().
						Uint32("ssrc", vh.Ssrc).
						Uint16("seq", vh.SequenceNumber).
						Msg("video RTP arrived but failed to unprotect")
				}
				e.c.diag.Emit("video", map[string]any{"event": "unprotect_failed", "ssrc": vh.Ssrc, "seq": vh.SequenceNumber})
				continue
			}
			vh = media.Header
			var cameraRevision uint64
			directCameraScoped := call != nil && !media.Epoch.Valid && !groupMode.Load()
			if directCameraScoped {
				var open bool
				cameraRevision, open = call.directCameraScope()
				if !open {
					if state := videoReceiveStates[media.receiver]; state != nil {
						videoFeedback.retire(state.feedback)
					}
					delete(videoReceiveStates, media.receiver)
					continue
				}
			}
			role := GroupVideoRole{}
			if call != nil && media.Epoch.Valid {
				role = call.videoRole(media.Epoch, media.UserJID, media.DeviceJID, media.PID, media.HasPID)
			}
			videoState := videoReceiveStates[media.receiver]
			if videoState == nil ||
				(directCameraScoped && videoState.directCameraRevision != cameraRevision) ||
				(media.Epoch.Valid && (videoState.participantEpoch != media.Epoch || videoState.role != role)) {
				// Never complete an access unit across a local camera cutover
				// or an authenticated group roster/key/role transition.
				videoState = newVideoReceiveState()
				videoState.participantEpoch = media.Epoch
				videoState.directCameraRevision = cameraRevision
				videoState.role = role
				videoReceiveStates[media.receiver] = videoState
			}
			if call != nil {
				scope := videoFeedbackScope{
					receiver: media.receiver, ssrc: vh.Ssrc,
					relayGeneration: packetGeneration, rosterGeneration: media.rosterGeneration,
					epoch: media.Epoch, group: groupMode.Load(),
					sender: media.UserJID, device: media.DeviceJID, pid: media.PID, hasPID: media.HasPID,
					cameraRevision: cameraRevision, role: role,
				}
				// The target may change even when the current assembler
				// can continue (for example, same-transaction roster completion).
				videoState.feedback = videoFeedback.bind(scope, time.Now())
			}
			videoReception.Observe(vh.Ssrc, vh.SequenceNumber, vh.Timestamp, uint64(time.Now().UnixMilli()), 90000)
			orientation := -1
			if vh.VideoExtension != nil {
				orientation = vh.VideoExtension.DisplayOrientation()
			}
			if e.c.diag != nil && videoWirePacket < videoWirePacketLimit {
				headerLen, _ := rtp.RtpHeaderByteLength(pkt)
				_, extension, _ := rtp.RtpExtensionProfileAndData(pkt)
				e.c.diag.Emit("video_wire", map[string]any{
					"event": "packet", "direction": "in", "call_id": callID,
					"packet": videoWirePacket, "frame": videoWireFrame,
					"ssrc": vh.Ssrc, "seq": vh.SequenceNumber, "rtp_ts": vh.Timestamp,
					"marker": vh.Marker, "header_hex": hex.EncodeToString(pkt[:headerLen]),
					"extension_hex": hex.EncodeToString(extension),
					"payload_bytes": len(media.Payload), "protected_bytes": len(pkt),
					"participant_id": media.ParticipantID,
				})
			}
			videoWirePacket++
			for _, ordered := range videoState.reorder.Push(rtp.VideoPacket{
				Sequence: vh.SequenceNumber, Timestamp: vh.Timestamp, Marker: vh.Marker,
				Orientation: orientation, Payload: media.Payload,
			}, time.Now()) {
				if ordered.Orientation >= 0 {
					videoState.orientation = ordered.Orientation
				}
				frame, complete, _ := videoState.assembler.Push(ordered.Sequence, ordered.Timestamp, ordered.Marker, ordered.Payload)
				if complete {
					if e.c.diag != nil && videoWireFrame < videoWireFrameLimit {
						e.c.diag.Emit("video_wire", map[string]any{
							"event": "access_unit", "direction": "in", "call_id": callID,
							"frame": videoWireFrame, "ssrc": vh.Ssrc, "rtp_ts": ordered.Timestamp,
							"idr": rtp.AUHasIDR(frame), "bytes": len(frame),
						})
					}
					videoWireFrame++
					e.c.diag.Emit("video", map[string]any{"event": "frame", "ssrc": vh.Ssrc, "bytes": len(frame)})
					// Snapshot this target: a late downstream request must
					// not follow the next relay or participant binding.
					var requestKeyframe func()
					if ticket := videoState.feedback; ticket != nil {
						handle := ticket.handle
						requestKeyframe = func() { videoFeedback.request(handle, time.Now()) }
					}
					deliveredParticipantFrame := false
					if call != nil {
						deliveredParticipantFrame = call.dispatchParticipantVideoFrame(ParticipantVideoFrame{
							Epoch:         media.Epoch,
							ParticipantID: media.ParticipantID,
							Sender:        media.UserJID,
							Device:        media.DeviceJID,
							PID:           media.PID,
							HasPID:        media.HasPID,
							SSRC:          vh.Ssrc,
							Timestamp:     ordered.Timestamp, RequestKeyframe: requestKeyframe,
							Orientation: videoFrameOrientation(videoState.orientation),
							ScreenShare: role.ScreenShare, RoleRevision: role.Revision,
							AccessUnit:           frame,
							directCameraScoped:   directCameraScoped,
							directCameraRevision: cameraRevision,
						})
					}
					delivered := deliveredParticipantFrame
					if directCameraScoped {
						currentRevision, open := call.directCameraScope()
						if !open || currentRevision != cameraRevision {
							continue
						}
					}
					if sink := callVideoSink(call); sink != nil {
						videoState.publishOrientation(sink)
						if err := sink.WriteVideo(frame); err != nil {
							log.Warn().Err(err).Uint32("ssrc", vh.Ssrc).Int("bytes", len(frame)).Msg("failed to write WhatsApp video frame to sink")
						} else {
							if videoFrameIn == 0 {
								log.Info().Uint32("ssrc", vh.Ssrc).Int("bytes", len(frame)).Msg("first WhatsApp video frame written to sink")
							}
							videoFrameIn++
							delivered = true
						}
					} else if !deliveredParticipantFrame {
						if videoSinkMissing == 0 {
							log.Warn().Uint32("ssrc", vh.Ssrc).Int("bytes", len(frame)).Msg("WhatsApp video frame arrived with no sink attached")
						}
						videoSinkMissing++
					}
					videoState.noteVideoDelivery(delivered)
				}
			}
			videoFeedback.observe(videoState.feedback, videoState.assembler.NeedsKeyframe(), time.Now())
			if vidIn++; vidIn == 1 {
				log.Info().Uint32("ssrc", vh.Ssrc).Msg("first video RTP demuxed from relay (NOT VALIDATED)")
				e.c.diag.Emit("meta", map[string]any{"event": "first_video_rtp_in", "call_id": callID, "ssrc": vh.Ssrc})
			}
			continue
		}
		if kind != mediaPayloadAudio {
			log.Debug().Uint8("payload_type", vh.PayloadType).Uint32("ssrc", vh.Ssrc).Msg("dropping unknown RTP payload")
			e.c.diag.Emit("rtp", map[string]any{
				"event": "unknown_payload", "pt": vh.PayloadType, "ssrc": vh.Ssrc,
				"seq": vh.SequenceNumber, "ts": vh.Timestamp,
			})
			continue
		}
		audio, ok := audioReceivers.DecodeAudio(pkt)
		if !ok {
			if unprotectFail++; unprotectFail == 1 {
				log.Warn().Uint32("ssrc", vh.Ssrc).Int("bytes", n).Msg("audio RTP failed participant authentication or decoding")
			}
			e.c.diag.Emit("srtp", map[string]any{"event": "audio_rejected", "ssrc": vh.Ssrc, "bytes": n})
			continue
		}
		audioReception.Observe(audio.SSRC, vh.SequenceNumber, audio.Timestamp, uint64(time.Now().UnixMilli()), audioConfig.clockRate())
		e.c.diag.Emit("rtp", map[string]any{
			"event": "in", "ssrc": audio.SSRC, "seq": vh.SequenceNumber,
			"ts": audio.Timestamp, "pt": vh.PayloadType, "marker": vh.Marker,
			"participant_id": audio.ParticipantID, "pid": audio.PID, "has_pid": audio.HasPID,
		})
		e.c.diag.Emit("srtp", map[string]any{
			"event": "frame_authenticated", "ssrc": audio.SSRC, "seq": vh.SequenceNumber,
			"participant_id": audio.ParticipantID, "pid": audio.PID, "has_pid": audio.HasPID,
		})
		if e.c.diag != nil {
			e.c.diag.Emit("media_in", map[string]any{
				"seq": vh.SequenceNumber, "samples": len(audio.PCM),
				"pcm_rms": rmsFloat32(audio.PCM), "participant_id": audio.ParticipantID,
			})
		}
		// Preserve authenticated participant identity and audio before aggregate playout.
		// With no listener, the existing mixer and direct sink remain unchanged.
		if call != nil {
			call.dispatchParticipantAudioFrame(audio, audioConfig.clockRate())
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		_, sink := callPlayerSink(call)
		var mixedMode, playoutStarted bool
		var playoutErr error
		if scope := audio.MixScope; scope.rosterGeneration != 0 {
			mixedMode, playoutStarted, playoutErr = audioPlayout.pushDirectScoped(scope, func() bool {
				return audioMixer.Current(scope)
			}, audio.Timestamp, audio.PCM, sink)
		} else {
			mixedMode, playoutStarted, playoutErr = audioPlayout.pushDirect(audio.Timestamp, audio.PCM, sink)
		}
		if mixedMode {
			audioMixer.AddScoped(audio.MixScope, audio.ParticipantID, audio.PCM)
		} else {
			if playoutErr != nil {
				log.Warn().Err(playoutErr).Msg("failed to write timestamp-aligned WhatsApp audio")
			}
			if playoutStarted {
				log.Info().Int("prefill_ms", audioPlayoutPrefillSamples*1000/SampleRate).Msg("started timestamp-aligned inbound audio playout")
			}
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if rtpIn++; rtpIn == 1 {
			if call != nil {
				call.markRelayReady()
			}
			log.Info().Msg("first authenticated inbound audio decoded from relay")
			e.c.diag.Emit("meta", map[string]any{"event": "first_rtp_in", "call_id": callID})
			if call != nil {
				call.setPhase(CallPhaseActive)
				if fn := call.onReadyFn(); fn != nil {
					fn()
				}
			}
		}
	}
}

func prepareWasmRelayStreamSSRCs(
	streamSSRCs [9]uint32,
	appDataSSRC uint32,
	random io.Reader,
) ([9]uint32, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/0911f20e97b858506a55ee6aa4f6a1ad73f19798/datasheets/group-video-reactions.md#L51-L65
	if random == nil {
		return [9]uint32{}, fmt.Errorf("meowcaller: relay stream SSRC random source is nil")
	}
	used := make(map[uint32]struct{}, len(streamSSRCs)+1)
	for _, ssrc := range streamSSRCs[:6] {
		if ssrc != 0 {
			used[ssrc] = struct{}{}
		}
	}
	if appDataSSRC != 0 {
		used[appDataSSRC] = struct{}{}
	}
	for i := 6; i < len(streamSSRCs); i++ {
		var selected bool
		for range 64 {
			var encoded [4]byte
			if _, err := io.ReadFull(random, encoded[:]); err != nil {
				return [9]uint32{}, fmt.Errorf("meowcaller: generate auxiliary video SSRC: %w", err)
			}
			candidate := binary.LittleEndian.Uint32(encoded[:])
			if candidate == 0 {
				continue
			}
			if _, exists := used[candidate]; exists {
				continue
			}
			streamSSRCs[i] = candidate
			used[candidate] = struct{}{}
			selected = true
			break
		}
		if !selected {
			return [9]uint32{}, fmt.Errorf("meowcaller: generate unique auxiliary video SSRC")
		}
	}
	return streamSSRCs, nil
}

func sendMediaSrtcpReceptionReports(
	sender *mediaSrtcpSender,
	stats rtp.RtcpSenderStats,
	nowMs uint64,
	reports []*rtp.RtcpReceptionReport,
	groupMedia bool,
	send func([]byte) error,
) (int, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/bab582d4e799292478ccba2f8a86f2164d4737c3/datasheets/group-media-rtcp-feedback.md#L148-L156
	if sender == nil || send == nil {
		return 0, fmt.Errorf("meowcaller: SRTCP sender or send callback is nil")
	}
	if !groupMedia || len(reports) == 0 {
		var report *rtp.RtcpReceptionReport
		if len(reports) > 0 {
			report = reports[0]
		}
		packet, err := sender.senderReport(stats, nowMs, report)
		if err != nil {
			return 0, err
		}
		return 1, send(packet)
	}
	sent := 0
	for _, report := range reports {
		packet, err := sender.groupSenderReport(stats, nowMs, report)
		if err != nil {
			return sent, err
		}
		if err = send(packet); err != nil {
			return sent, err
		}
		sent++
	}
	return sent, nil
}

func handleGroupAppDataReaction(
	call *Call,
	receiver *appDataReceiver,
	media unprotectedParticipantMedia,
) (bool, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L10-L19
	reaction, ok, err := receiver.receive(media.Payload)
	if err != nil || !ok || call == nil {
		return false, err
	}
	if fn := call.onReactionFn(); fn != nil {
		fn(CallReaction{
			Emoji: reaction.emoji, ParticipantID: media.ParticipantID,
			Sender: media.UserJID, Device: media.DeviceJID,
			PID: media.PID, HasPID: media.HasPID,
			Removed: reaction.emoji == "",
		})
	}
	return true, nil
}

// callPlayerSink returns a Call's current Player and sink, tolerating a nil Call (an
// outbound call may never have had one attached).
func callPlayerSink(call *Call) (*Player, AudioSink) {
	if call == nil {
		return nil, nil
	}
	return call.playerAndSink()
}

// callVideoSink returns a Call's inbound-video sink, tolerating a nil Call.
func callVideoSink(call *Call) VideoSink {
	if call == nil {
		return nil
	}
	return call.videoSinkRef()
}

const defaultVideoRtpStepSamples = 90000 / 30

const (
	videoWirePacketLimit = 120
	videoWireFrameLimit  = 30
)

func videoRtpDurationSamples(duration time.Duration) uint32 {
	if duration <= 0 {
		return defaultVideoRtpStepSamples
	}
	samples := uint32((duration.Nanoseconds()*90000 + int64(time.Second)/2) / int64(time.Second))
	if samples == 0 {
		return defaultVideoRtpStepSamples
	}
	return samples
}

// videoSender packetizes encoded H.264 access units (Annex-B) into PT-97 RTP, E2E-SRTP
// protects them with the video pipeline, and sends them to the relay. The send path is
// fed encoded H.264 (e.g. from the VideoBridge / WebCodecs), not raw frames.
//
// Live outbound video interoperability remains unverified.
type videoSender struct {
	mediaContext     context.Context
	cancelMedia      context.CancelCauseFunc
	mu               sync.Mutex
	pipe             *MediaPipeline
	stream           *rtp.VideoRtpStream
	ch               videoPacketSender
	ssrc             uint32
	callID           string
	frame            uint64
	logged           bool
	active           bool
	sendGated        bool
	keyframeRequired bool
	relayGeneration  uint64 // observed under mu, independent of migration callback timing
	requestIDR       func()
	log              zerolog.Logger
	diag             *diag.Recorder
}

// videoPacketSender is the relay channel as the video sender uses it.
type videoPacketSender interface {
	Send(packet []byte) (int, error)
	BufferedAmount() uint64
}

// videoCongestionBufferedBytes is the transport backlog past which an access unit
// not yet started is dropped whole: WhatsApp's own
// voip_settings.vid_rc.sctp_buffer_high_threshold_bytes.
const videoCongestionBufferedBytes = 15000

type mediaSrtcpSender struct {
	retired bool
	mu      sync.Mutex
	keys    srtp.E2eSrtpKeys
	ssrc    uint32
	cname   [rtp.WhatsappRtcpCnameLen]byte
	profile bool
	index   uint32
}

type mediaSrtcpReceiver struct {
	retired bool
	mu      sync.Mutex
	keys    srtp.E2eSrtpKeys
}

func newMediaSrtcpReceiver(callKey []byte, peerLID string) (*mediaSrtcpReceiver, error) {
	keys, err := srtp.DeriveE2eSrtcpKeys(callKey, rtp.FormatE2ESrtpParticipantID(peerLID))
	if err != nil {
		return nil, err
	}
	return &mediaSrtcpReceiver{keys: keys}, nil
}

func (r *mediaSrtcpReceiver) rekey(callKey []byte, peerLID string) error {
	keys, err := srtp.DeriveE2eSrtcpKeys(callKey, rtp.FormatE2ESrtpParticipantID(peerLID))
	if err != nil {
		return err
	}
	return r.installKeys(keys)
}

func (r *mediaSrtcpReceiver) retire() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.retired = true
	r.keys = srtp.E2eSrtpKeys{}
}

func (r *mediaSrtcpReceiver) installKeys(keys srtp.E2eSrtpKeys) error {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/wacore/src/voip/e2e_srtp.rs#L34-L70
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.retired {
		return errMediaKeysRetired
	}
	r.keys = keys
	return nil
}

func (r *mediaSrtcpReceiver) unprotect(senderSSRC uint32, packet []byte) ([]byte, uint32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.retired {
		return nil, 0, false
	}
	return srtp.UnprotectSrtcp(&r.keys, senderSSRC, packet)
}

func newMediaSrtcpSender(callKey []byte, selfLID string, ssrc uint32, profile bool) (*mediaSrtcpSender, error) {
	keys, err := srtp.DeriveE2eSrtcpKeys(callKey, rtp.FormatE2ESrtpParticipantID(selfLID))
	if err != nil {
		return nil, err
	}
	var entropy [12]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return nil, err
	}
	return &mediaSrtcpSender{
		keys: keys, ssrc: ssrc, cname: rtp.BuildWhatsappRtcpCname(entropy),
		profile: profile, index: 1,
	}, nil
}

func (s *mediaSrtcpSender) retire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retired = true
	s.keys = srtp.E2eSrtpKeys{}
}

func (s *mediaSrtcpSender) installKeys(keys srtp.E2eSrtpKeys) error {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/wacore/src/voip/e2e_srtp.rs#L34-L70
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retired {
		return errMediaKeysRetired
	}
	s.keys = keys
	return nil
}

func (s *mediaSrtcpSender) senderReport(stats rtp.RtcpSenderStats, nowMs uint64, report *rtp.RtcpReceptionReport) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retired {
		return nil, errMediaKeysRetired
	}
	plain := rtp.BuildSenderReportWithSdesAndReception(s.ssrc, &stats, nowMs, &s.cname, report, s.profile)
	packet, err := srtp.ProtectSrtcp(&s.keys, s.ssrc, s.index, plain)
	if err == nil {
		s.index++
	}
	return packet, err
}

func (s *mediaSrtcpSender) groupSenderReport(stats rtp.RtcpSenderStats, nowMs uint64, report *rtp.RtcpReceptionReport) ([]byte, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/6e202a6d6ec5a9384bae6ccbe621966edeee6592/datasheets/group-media-rtcp-feedback.md#L53-L75
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retired {
		return nil, errMediaKeysRetired
	}
	plain := rtp.BuildGroupSenderReport(s.ssrc, &stats, nowMs, report, rtp.RTCPGroupReportExtension{})
	packet, err := srtp.ProtectSrtcp(&s.keys, s.ssrc, s.index, plain)
	if err == nil {
		s.index++
	}
	return packet, err
}

func (s *mediaSrtcpSender) pictureLossIndication(mediaSSRC uint32) ([]byte, error) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/wacore/src/voip/e2e_srtp.rs#L34-L70
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retired {
		return nil, errMediaKeysRetired
	}
	plain := rtp.BuildPictureLossIndication(s.ssrc, mediaSSRC, s.profile)
	packet, err := srtp.ProtectSrtcp(&s.keys, s.ssrc, s.index, plain[:])
	if err == nil {
		s.index++
	}
	return packet, err
}

func (vs *videoSender) protectAccessUnit(au []byte, duration time.Duration) [][]byte {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return vs.protectAccessUnitLocked(au, duration, 0)
}

// packVideoAccessUnit parses Annex-B once and sizes the packed NAL stream
// before copying. AUDs are not sent; subsequent NALs retain four-byte separators.
func packVideoAccessUnit(au []byte, requireIDR bool) ([]byte, bool) {
	nalus := rtp.SplitAnnexB(au)
	var idr bool
	var size int
	for _, n := range nalus {
		if len(n) == 0 || n[0]&0x1f == 9 {
			continue
		}
		idr = idr || n[0]&0x1f == 5
		if size != 0 {
			size += 4
		}
		size += len(n)
	}
	if size == 0 || (requireIDR && !idr) {
		return nil, idr
	}
	packed := make([]byte, 0, size)
	for _, n := range nalus {
		if len(n) == 0 || n[0]&0x1f == 9 {
			continue
		}
		if len(packed) > 0 {
			packed = append(packed, 0, 0, 0, 1)
		}
		packed = append(packed, n...)
	}
	return packed, idr
}

func (vs *videoSender) protectAccessUnitLocked(au []byte, duration time.Duration, orientation uint8) [][]byte {
	if !vs.active || vs.sendGated {
		return nil
	}
	packedAccessUnit, idr := packVideoAccessUnit(au, vs.keyframeRequired)
	if len(packedAccessUnit) == 0 {
		return nil
	}
	// WhatsApp fragments the complete Annex-B access unit as one RTP NAL unit.
	payloads := rtp.PackageH264NALU(packedAccessUnit)
	captureWire := vs.diag != nil && vs.frame < videoWireFrameLimit
	if captureWire {
		vs.diag.Emit("video_wire", map[string]any{
			"event": "access_unit", "direction": "out", "call_id": vs.callID,
			"frame": vs.frame, "ssrc": vs.ssrc, "idr": idr, "bytes": len(au),
			"duration_ms": duration.Milliseconds(),
		})
	}
	vs.stream.SetTimestampStride(videoRtpDurationSamples(duration))
	mediaFrameInfo := rtp.VideoMediaFrameInfoDelta
	if idr {
		mediaFrameInfo = rtp.VideoMediaFrameInfoIDR
	}
	// The CVO receiver rotation occupies only the two low bits.
	mediaFrameInfo |= orientation & 0x03
	packets := make([][]byte, 0, len(payloads))
	for i, payload := range payloads {
		header := vs.stream.NextPacket(i == len(payloads)-1, mediaFrameInfo)
		packet, err := vs.pipe.ProtectRTP(&header, payload)
		if err != nil {
			// Never submit an incomplete access unit or clear the recovery gate.
			vs.keyframeRequired = true
			return nil
		}
		packets = append(packets, packet)
		if captureWire {
			headerBytes := rtp.EncodeRtpHeader(&header)
			_, extension, _ := rtp.RtpExtensionProfileAndData(headerBytes)
			vs.diag.Emit("video_wire", map[string]any{
				"event": "packet", "direction": "out", "call_id": vs.callID,
				"frame": vs.frame, "packet": i, "ssrc": header.Ssrc,
				"seq": header.SequenceNumber, "rtp_ts": header.Timestamp, "marker": header.Marker,
				"header_hex":    hex.EncodeToString(headerBytes),
				"extension_hex": hex.EncodeToString(extension),
				"payload_bytes": len(payload), "protected_bytes": len(packet),
			})
		}
	}
	if len(packets) > 0 && idr {
		vs.keyframeRequired = false
	}
	return packets
}

// relayReconnected holds video for a fresh IDR after the relay channel was
// replaced, and asks the source for one.
func (vs *videoSender) relayReconnected() {
	if vs == nil {
		return
	}
	vs.mu.Lock()
	vs.keyframeRequired = true
	live := vs.active && !vs.sendGated
	vs.mu.Unlock()
	if live && vs.requestIDR != nil {
		vs.requestIDR()
	}
}

func (vs *videoSender) enable(sendGated bool) {
	vs.mu.Lock()
	needsRecovery := !vs.active || (vs.sendGated && !sendGated)
	vs.active = true
	vs.sendGated = sendGated
	vs.keyframeRequired = vs.keyframeRequired || needsRecovery
	vs.mu.Unlock()
}

func (vs *videoSender) disable() {
	vs.mu.Lock()
	vs.active = false
	vs.sendGated = false
	vs.keyframeRequired = true
	vs.mu.Unlock()
}

// peerRequestedKeyframe passes a peer's PLI/FIR on to the source without gating
// our own stream on it.
func (vs *videoSender) peerRequestedKeyframe() {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/wacore/src/voip/engine.rs#L2205-L2215
	if vs != nil && vs.requestIDR != nil {
		vs.requestIDR()
	}
}

// send submits one access unit, or reports a recoverable drop. Transport write
// failures still cancel the owning media session. Request callbacks run unlocked.
func (vs *videoSender) send(au []byte, duration time.Duration) error {
	return vs.sendIfCurrent(au, duration, nil)
}

func (vs *videoSender) sendIfCurrent(au []byte, duration time.Duration, current func() bool) error {
	return vs.sendOrientedIfCurrent(au, duration, 0, current)
}

func (vs *videoSender) sendOrientedIfCurrent(au []byte, duration time.Duration, orientation uint8, current func() bool) error {
	if vs == nil {
		return ErrVideoFrameDropped
	}
	err, askIDR := vs.sendLocked(au, duration, orientation, current)
	if askIDR && vs.requestIDR != nil {
		vs.requestIDR()
	}
	return err
}

func (vs *videoSender) sendLocked(au []byte, duration time.Duration, orientation uint8, current func() bool) (error, bool) {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	if vs.mediaContext != nil && vs.mediaContext.Err() != nil {
		return context.Cause(vs.mediaContext), false
	}
	if vs.ch == nil || len(au) == 0 {
		vs.keyframeRequired = true
		return ErrVideoFrameDropped, false
	}
	if !vs.active || vs.sendGated {
		return ErrVideoFrameDropped, false
	}
	if current != nil && !current() {
		vs.keyframeRequired = true
		return ErrVideoFrameDropped, false
	}
	// Capture the generation before packetization. Migration installs a new
	// channel before it can notify this sender (which holds mu here), so the
	// generation check must itself close the delta-frame gate.
	link, generationBound := vs.ch.(*relayLink)
	generation := uint64(0)
	if generationBound {
		generation = link.generation()
		if generation != vs.relayGeneration {
			vs.relayGeneration = generation
			vs.keyframeRequired = true
			if !rtp.AUHasIDR(au) {
				return ErrVideoFrameDropped, true
			}
		}
	}
	if vs.ch.BufferedAmount() > videoCongestionBufferedBytes {
		ask := videoCongestionRecovery(&vs.keyframeRequired, rtp.AUHasIDR(au))
		return ErrVideoFrameDropped, ask
	}
	packets := vs.protectAccessUnitLocked(au, duration, orientation)
	if len(packets) == 0 {
		vs.keyframeRequired = true
		return ErrVideoFrameDropped, false
	}
	sent := 0
	wireBytes := 0
	for _, pkt := range packets {
		if current != nil && !current() {
			// The receiver may have part of this access unit. Keep the
			// recovery gate closed until an authorized IDR comes through.
			vs.keyframeRequired = true
			return ErrVideoFrameDropped, false
		}
		var err error
		if generationBound {
			_, err = sendMediaTaskPacketForGeneration(vs.mediaContext, vs.cancelMedia, "video RTP sender", link, generation, pkt)
		} else {
			_, err = sendMediaTaskPacket(vs.mediaContext, vs.cancelMedia, "video RTP sender", vs.ch.Send, pkt)
		}
		if err != nil {
			vs.keyframeRequired = true
			if generationBound && (err == errRelayGenerationChanged || err == errRelayMediaCongested) {
				return ErrVideoFrameDropped, true
			}
			return err, false
		}
		sent++
		wireBytes += len(pkt)
	}
	frame := vs.frame
	if sent > 0 {
		vs.frame++
		if frame < 10 || frame%30 == 0 {
			vs.diag.Emit("video_out", map[string]any{
				"event": "frame", "call_id": vs.callID, "frame": frame,
				"ssrc": vs.ssrc, "rtp_ts": vs.pipe.SenderStats().RtpTimestamp,
				"packets": sent, "access_unit_bytes": len(au),
				"wire_bytes": wireBytes, "duration_ms": duration.Milliseconds(),
				"duration_samples": videoRtpDurationSamples(duration),
			})
		}
	}
	if sent > 0 && !vs.logged {
		vs.logged = true
		vs.log.Info().
			Int("packets", sent).
			Uint32("ssrc", vs.ssrc).
			Msg("first video RTP sent to relay, outbound video flowing")
	}
	return nil, false
}

// rmsFloat32 returns the root-mean-square level of a PCM frame, a cheap loudness
// metric for the media diagnostic streams (avoids inlining raw float32 PCM).
func rmsFloat32(f []float32) float64 {
	if len(f) == 0 {
		return 0
	}
	var sum float64
	for _, s := range f {
		sum += float64(s) * float64(s)
	}
	return math.Sqrt(sum / float64(len(f)))
}
