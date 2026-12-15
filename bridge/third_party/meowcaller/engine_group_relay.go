package meowcaller

import (
	"bytes"
	"fmt"
	"sync"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/stun"
)

type groupRelayAllocateState struct {
	mu          sync.RWMutex
	packet      []byte
	key         []byte
	order       groupRelaySubscriptionOrder
	pids        []uint32
	hbhFECSSRCs [2]uint32
}

func newGroupRelayAllocateStateWithHBHFEC(
	initial, initialKey []byte,
	hbhFECSSRCs [2]uint32,
) *groupRelayAllocateState {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/89ebce510859a415ef19e9b5d74b0006b60ba634/datasheets/group-video-reactions.md#L47-L53
	return &groupRelayAllocateState{
		packet:      bytes.Clone(initial),
		key:         bytes.Clone(initialKey),
		hbhFECSSRCs: hbhFECSSRCs,
	}
}

func (s *groupRelayAllocateState) needsUpdate(relayTx, rosterTx uint32, pids []uint32) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.order.accepts(relayTx, rosterTx) || s.order.acceptsCompletion(relayTx, rosterTx, s.pids, pids)
}

// Return the committed transaction order as a value, without exposing mutable
// state or treating an in-flight allocation as committed.
func (s *groupRelayAllocateState) committedOrder() groupRelaySubscriptionOrder {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.order
}

func (s *groupRelayAllocateState) Current() []byte {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a9e4195fb846a730f30ce98c26a7d1c03993fdb2/datasheets/group-media-relay-refresh.md#L60
	s.mu.RLock()
	defer s.mu.RUnlock()
	return bytes.Clone(s.packet)
}

// Match only the successfully submitted current allocation; a response for
// superseded credentials or subscriptions must never describe the new allocation.
func (s *groupRelayAllocateState) matchesResponse(packet []byte) bool {
	mt, ok := stun.StunMessageType(packet)
	if !ok || (mt != stun.MsgAllocateSuccess && mt != stun.MsgAllocateError) {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	requestType, requestOK := stun.StunMessageType(s.packet)
	want, wantOK := stun.StunTransactionID(s.packet)
	got, gotOK := stun.StunTransactionID(packet)
	return requestOK && requestType == stun.MsgAllocateRequest && wantOK && gotOK && bytes.Equal(want, got)
}

// Snapshot the submitted allocation transaction, never a pending request.
func (s *groupRelayAllocateState) currentTransaction() ([12]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	mt, valid := stun.StunMessageType(s.packet)
	tx, ok := stun.StunTransactionID(s.packet)
	if !valid || mt != stun.MsgAllocateRequest || !ok || len(tx) != 12 {
		return [12]byte{}, false
	}
	return [12]byte(tx), true
}

func (s *groupRelayAllocateState) SendCurrent(send func([]byte) error) error {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/bcfb7f0c076b131422c22f024dfff080448e70f4/datasheets/group-media-relay-refresh.md#L59-L67
	if send == nil {
		return fmt.Errorf("meowcaller: relay keepalive send is nil")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return send(s.packet)
}

func (s *groupRelayAllocateState) ApplyWithSubscriptions(
	endpoint *relayEndpoint,
	relayUpdate *groupCallRelay,
	rosterTx uint32,
	streamSSRCs [9]uint32,
	appDataSSRC uint32,
	participantPIDs []uint32,
	transactionID [12]byte,
	send func([]byte) error,
) (bool, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/99134bb900df3ee83a69d9a38112e623817597ae/datasheets/group-video-reactions.md#L36-L50
	if relayUpdate == nil {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.order.accepts(relayUpdate.TransactionID, rosterTx) &&
		!s.order.acceptsCompletion(relayUpdate.TransactionID, rosterTx, s.pids, participantPIDs) {
		return false, nil
	}
	if endpoint == nil || endpoint.relayName == "" || len(endpoint.addresses) == 0 ||
		endpoint.addresses[0].ipv4 == "" || endpoint.addresses[0].port == 0 {
		return false, fmt.Errorf("meowcaller: active relay endpoint is incomplete")
	}
	if len(relayUpdate.Key) == 0 {
		return false, fmt.Errorf("meowcaller: group relay has no key")
	}
	if send == nil {
		return false, fmt.Errorf("meowcaller: group relay send is nil")
	}

	matched, err := resolveGroupRelayEndpoint(endpoint, relayUpdate)
	if err != nil {
		return false, err
	}
	if matched == nil {
		return false, fmt.Errorf("meowcaller: active relay %s missing from group allocation", endpoint.relayName)
	}
	endpointXOR, ok := stun.EncodeXorRelayEndpoint(endpoint.addresses[0].ipv4, endpoint.addresses[0].port)
	if !ok {
		return false, fmt.Errorf("meowcaller: active relay IPv4 is malformed")
	}
	packet := stun.BuildWasmStunAllocateRequestWithGroupSubscriptionsAndHBHFEC(
		transactionID,
		relayUpdate.Tokens[matched.TokenID],
		endpointXOR,
		streamSSRCs,
		appDataSSRC,
		s.hbhFECSSRCs,
		participantPIDs,
		relayUpdate.Key,
	)
	if err := send(packet); err != nil {
		return false, err
	}
	s.packet = append(s.packet[:0], packet...)
	s.key = append(s.key[:0], relayUpdate.Key...)
	s.order.commit(relayUpdate.TransactionID, rosterTx)
	s.pids = append(s.pids[:0], participantPIDs...)
	return true, nil
}

func buildRelayBindingSuccess(request, integrityKey []byte) ([]byte, bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a9e4195fb846a730f30ce98c26a7d1c03993fdb2/datasheets/group-media-relay-refresh.md#L72-L92
	messageType, ok := stun.StunMessageType(request)
	if !ok || messageType != stun.MsgBindingRequest || len(integrityKey) == 0 {
		return nil, false
	}
	transactionID, ok := stun.StunTransactionID(request)
	if !ok || len(transactionID) != 12 {
		return nil, false
	}
	var transaction [12]byte
	copy(transaction[:], transactionID)
	return stun.EncodeStunRequest(stun.MsgBindingSuccess, transaction, nil, integrityKey, true), true
}

func (s *groupRelayAllocateState) SendBindingSuccess(
	request []byte,
	send func([]byte) error,
) ([]byte, bool, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/bcfb7f0c076b131422c22f024dfff080448e70f4/datasheets/group-media-relay-refresh.md#L77-L111
	if send == nil {
		return nil, false, fmt.Errorf("meowcaller: relay binding-success send is nil")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	response, ok := buildRelayBindingSuccess(request, s.key)
	if !ok {
		return nil, false, nil
	}
	if err := send(response); err != nil {
		return response, true, err
	}
	return response, true, nil
}

func groupRelayData(update groupCallUpdate, inbound bool) (*relayData, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/a9e4195fb846a730f30ce98c26a7d1c03993fdb2/datasheets/group-media-relay-refresh.md#L64-L92
	if update.Relay == nil {
		return nil, fmt.Errorf("meowcaller: group call has no authoritative relay")
	}
	groupRelay := update.Relay
	if err := validateGroupRelayEndpointDuplicates(groupRelay); err != nil {
		return nil, err
	}
	rd := &relayData{
		relayKeyASCII: bytes.Clone(groupRelay.Key),
		relayTokens:   cloneByteSlices(groupRelay.Tokens),
	}
	for _, endpoint := range groupRelay.Endpoints {
		if endpoint.IPv4 == "" || endpoint.Port == 0 {
			continue
		}
		rd.endpoints = append(rd.endpoints, relayEndpoint{
			relayID: endpoint.RelayID, relayName: endpoint.RelayName,
			tokenID: endpoint.TokenID, authTokenID: endpoint.AuthTokenID,
			isFNA:     endpoint.IsFNA,
			addresses: []relayAddress{{ipv4: endpoint.IPv4, port: endpoint.Port}},
		})
	}
	preferred := getMediaRelayEndpoint(rd, inbound)
	if !usableRelayEndpoint(rd, preferred) || preferred.relayName == "" {
		return nil, fmt.Errorf("meowcaller: group relay has no usable elected endpoint")
	}
	return rd, nil
}

func connectedRemoteParticipantPIDs(update groupCallUpdate, selfID string) []uint32 {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/99134bb900df3ee83a69d9a38112e623817597ae/datasheets/group-video-reactions.md#L40-L50
	var pids []uint32
	for _, participant := range update.Participants {
		if participant.State != "connected" {
			continue
		}
		for _, device := range participant.Devices {
			if !device.HasPID || rtp.FormatE2ESrtpParticipantID(device.JID.String()) == selfID {
				continue
			}
			pids = append(pids, device.PID)
		}
	}
	return pids
}

// groupRelayMigrationTarget returns the endpoint a group call's media has to
// move to when a new allocation no longer lists the relay it is connected to,
// or nil when the current relay is still part of it.
func groupRelayMigrationTarget(current *relayEndpoint, relayUpdate *groupCallRelay, inbound bool) (*relayEndpoint, error) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/5d8f97fe2d73f96d2e042769b432be56b6dc747b/wacore/src/voip/engine.rs#L1883-L1948
	if relayUpdate == nil {
		return nil, nil
	}
	matched, err := resolveGroupRelayEndpoint(current, relayUpdate)
	if err != nil || matched != nil {
		return nil, err
	}
	rd, err := groupRelayData(groupCallUpdate{Relay: relayUpdate}, inbound)
	if err != nil {
		return nil, err
	}
	target := *getMediaRelayEndpoint(rd, inbound)
	return &target, nil
}
