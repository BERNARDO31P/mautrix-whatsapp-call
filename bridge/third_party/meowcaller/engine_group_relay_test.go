package meowcaller

import (
	"bytes"
	"errors"
	"testing"

	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/stun"
	"go.mau.fi/whatsmeow/types"
)

func TestGroupRelayDataSelectsCaptureAddressAndCredentials(t *testing.T) {
	update := groupCallUpdate{Relay: &groupCallRelay{
		Key:    bytes.Repeat([]byte{0x21}, 16),
		Tokens: [][]byte{bytes.Repeat([]byte{0x42}, 174)},
		Endpoints: []groupCallRelayEndpoint{{
			RelayID: 7, RelayName: "zrh1c01", TokenID: 0,
			IPv4: "157.240.17.62", Port: 3478,
		}},
	}}
	rd, err := groupRelayData(update, false)
	if err != nil {
		t.Fatalf("groupRelayData: %v", err)
	}
	endpoint := getMediaRelayEndpoint(rd, false)
	if endpoint == nil || endpoint.relayName != "zrh1c01" || len(endpoint.addresses) != 1 ||
		endpoint.addresses[0].ipv4 != "157.240.17.62" ||
		endpoint.addresses[0].port != 3478 {
		t.Fatalf("selected endpoint = %+v", endpoint)
	}
	if !bytes.Equal(rd.relayKeyASCII, update.Relay.Key) ||
		!bytes.Equal(rd.relayTokens[0], update.Relay.Tokens[0]) {
		t.Fatal("group relay credentials were not copied")
	}
	rd.relayKeyASCII[0] ^= 0xff
	if bytes.Equal(rd.relayKeyASCII, update.Relay.Key) {
		t.Fatal("relay key aliases the signaling snapshot")
	}
}

func TestGroupRelayAllocateStateCarriesParticipantSubscriptions(t *testing.T) {
	initial := []byte{0x00, 0x01, 0x02}
	key := bytes.Repeat([]byte{0x24}, 16)
	token := bytes.Repeat([]byte{0x42}, 174)
	hbhFEC := [2]uint32{0x11223344, 0x55667788}
	state := newGroupRelayAllocateStateWithHBHFEC(initial, key, hbhFEC)
	endpoint := &relayEndpoint{
		relayName: "zrh1c01",
		addresses: []relayAddress{{ipv4: "157.240.17.62", port: 3478}},
	}
	relayUpdate := &groupCallRelay{
		TransactionID: 4, Key: key, Tokens: [][]byte{token},
		Endpoints: []groupCallRelayEndpoint{{RelayName: "zrh1c01", TokenID: 0, IPv4: "157.240.17.62", Port: 3478}},
	}
	streamSSRCs := [9]uint32{1, 2, 3, 4, 5, 6, 7, 8, 9}
	appDataSSRC := uint32(10)
	pids := []uint32{31, 47}
	transactionID := [12]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}
	var sent []byte
	changed, err := state.ApplyWithSubscriptions(
		endpoint,
		relayUpdate,
		1,
		streamSSRCs,
		appDataSSRC,
		pids,
		transactionID,
		func(packet []byte) error {
			sent = bytes.Clone(packet)
			return nil
		},
	)
	if err != nil || !changed {
		t.Fatalf("ApplyWithSubscriptions = (%v, %v), want (true, nil)", changed, err)
	}
	endpointXOR, _ := stun.EncodeXorRelayEndpoint("157.240.17.62", 3478)
	want := stun.BuildWasmStunAllocateRequestWithGroupSubscriptionsAndHBHFEC(
		transactionID, token, endpointXOR, streamSSRCs, appDataSSRC, hbhFEC, pids, key,
	)
	if !bytes.Equal(sent, want) {
		t.Fatalf("group allocate = %x, want %x", sent, want)
	}
	current := state.Current()
	if !bytes.Equal(current, want) {
		t.Fatal("current allocation differs from submitted packet")
	}
	current[0] ^= 0xff
	if !bytes.Equal(state.Current(), want) {
		t.Fatal("returned allocation aliases internal state")
	}
}

func TestGroupRelayAllocateSendFailureDoesNotCommitRotation(t *testing.T) {
	initial := []byte{0x00, 0x01, 0x02}
	initialKey := bytes.Repeat([]byte{0x12}, 16)
	state := newGroupRelayAllocateStateWithHBHFEC(initial, initialKey, [2]uint32{})
	endpoint := &relayEndpoint{
		relayName: "zrh1c01",
		addresses: []relayAddress{{ipv4: "157.240.17.62", port: 3478}},
	}
	relayUpdate := &groupCallRelay{
		TransactionID: 1,
		Key:           bytes.Repeat([]byte{0x24}, 16),
		Tokens:        [][]byte{bytes.Repeat([]byte{0x42}, 174)},
		Endpoints:     []groupCallRelayEndpoint{{RelayName: "zrh1c01", TokenID: 0, IPv4: "157.240.17.62", Port: 3478}},
	}
	sendErr := errors.New("relay unavailable")
	changed, err := state.ApplyWithSubscriptions(
		endpoint, relayUpdate, 1, [9]uint32{}, 0, nil, [12]byte{},
		func([]byte) error { return sendErr },
	)
	if !errors.Is(err, sendErr) || changed {
		t.Fatalf("failed ApplyWithSubscriptions = (%v, %v)", changed, err)
	}
	if got := state.Current(); !bytes.Equal(got, initial) {
		t.Fatalf("current allocate after failure = %x, want %x", got, initial)
	}
}

func TestConnectedRemoteParticipantPIDsExcludesSelfAndInactive(t *testing.T) {
	self := types.JID{User: "100", Server: types.HiddenUserServer, Device: 1}
	remote := types.JID{User: "200", Server: types.HiddenUserServer, Device: 2}
	inactive := types.JID{User: "300", Server: types.HiddenUserServer, Device: 3}
	update := groupCallUpdate{Participants: []groupCallParticipant{
		{State: "connected", Devices: []groupCallDevice{{JID: self, PID: 11, HasPID: true}}},
		{State: "connected", Devices: []groupCallDevice{{JID: remote, PID: 22, HasPID: true}}},
		{State: "ringing", Devices: []groupCallDevice{{JID: inactive, PID: 33, HasPID: true}}},
	}}
	got := connectedRemoteParticipantPIDs(update, rtp.FormatE2ESrtpParticipantID(self.String()))
	if len(got) != 1 || got[0] != 22 {
		t.Fatalf("connected remote PIDs = %v, want [22]", got)
	}
}

func TestGroupRelaySubscriptionsRefreshWithoutCredentialRotation(t *testing.T) {
	key := bytes.Repeat([]byte{0x24}, 16)
	token := bytes.Repeat([]byte{0x42}, 174)
	state := newGroupRelayAllocateStateWithHBHFEC(nil, key, [2]uint32{})
	endpoint := &relayEndpoint{relayName: "relay", addresses: []relayAddress{{ipv4: "192.0.2.1", port: 3478}}}
	relay := &groupCallRelay{TransactionID: 4, Key: key, Tokens: [][]byte{token}, Endpoints: []groupCallRelayEndpoint{{RelayName: "relay", IPv4: "192.0.2.1", Port: 3478}}}
	var sent []byte
	apply := func(roster uint32, pids []uint32, sendErr error) (bool, error) {
		return state.ApplyWithSubscriptions(endpoint, relay, roster, [9]uint32{}, 0, pids, [12]byte{byte(roster)}, func(packet []byte) error {
			if sendErr != nil {
				return sendErr
			}
			sent = bytes.Clone(packet)
			return nil
		})
	}
	if changed, err := apply(7, []uint32{31, 47}, nil); !changed || err != nil {
		t.Fatalf("initial: %v %v", changed, err)
	}
	initial := state.Current()
	if tx, ok := state.currentTransaction(); !ok || tx != [12]byte{7} {
		t.Fatalf("initial committed transaction = %v, valid=%v", tx, ok)
	}
	if order := state.committedOrder(); order.accepts(4, 7) || !order.accepts(4, 8) {
		t.Fatal("committed order did not filter duplicate and admit newer roster")
	}
	failure := errors.New("send failed")
	if changed, err := apply(8, []uint32{47}, failure); changed || !errors.Is(err, failure) {
		t.Fatalf("failure: %v %v", changed, err)
	}
	if !bytes.Equal(initial, state.Current()) {
		t.Fatal("failed send changed packet")
	}
	if tx, ok := state.currentTransaction(); !ok || tx != [12]byte{7} {
		t.Fatal("failed submission changed the committed transaction")
	}
	if !state.committedOrder().accepts(4, 8) {
		t.Fatal("failed send suppressed retry")
	}
	if changed, err := apply(8, []uint32{47}, nil); !changed || err != nil {
		t.Fatalf("retry: %v %v", changed, err)
	}
	if tx, ok := state.currentTransaction(); !ok || tx != [12]byte{8} {
		t.Fatal("successful submission did not update the committed transaction")
	}
	xor, _ := stun.EncodeXorRelayEndpoint("192.0.2.1", 3478)
	want := stun.BuildWasmStunAllocateRequestWithGroupSubscriptionsAndHBHFEC([12]byte{8}, token, xor, [9]uint32{}, 0, [2]uint32{}, []uint32{47}, key)
	if !bytes.Equal(sent, want) || !bytes.Equal(state.Current(), want) {
		t.Fatal("updated subscription packet incorrect")
	}
	if changed, err := apply(7, []uint32{31, 47}, nil); changed || err != nil {
		t.Fatalf("stale roster: %v %v", changed, err)
	}
	if changed, err := apply(9, nil, nil); !changed || err != nil {
		t.Fatalf("empty roster: %v %v", changed, err)
	}
}

func TestGroupRelaySnapshotRetainsCredentialsOnRosterOnlyUpdate(t *testing.T) {
	previous := &groupCallRelay{TransactionID: 4}
	for _, next := range []*groupCallRelay{nil, {TransactionID: 3}, {TransactionID: 4}} {
		if selectGroupRelaySnapshot(previous, next) != previous {
			t.Fatal("credentials replaced without rotation")
		}
	}
	next := &groupCallRelay{TransactionID: 5}
	if selectGroupRelaySnapshot(previous, next) != next || selectGroupRelaySnapshot(nil, next) != next {
		t.Fatal("new credentials refused")
	}
}

func TestRelayBindingAndAllocationResponseCorrelation(t *testing.T) {
	key := []byte("test-key")
	tx := [12]byte{1}
	other := [12]byte{2}
	request := stun.EncodeStunRequest(stun.MsgAllocateRequest, tx, nil, key, false)
	state := newGroupRelayAllocateStateWithHBHFEC(request, key, [2]uint32{})
	for _, kind := range []uint16{stun.MsgAllocateSuccess, stun.MsgAllocateError} {
		match := stun.EncodeStunRequest(kind, tx, nil, nil, false)
		wrong := stun.EncodeStunRequest(kind, other, nil, nil, false)
		if !state.matchesResponse(match) || state.matchesResponse(wrong) || state.matchesResponse(match[:19]) {
			t.Fatal("allocation response correlation failed")
		}
	}
	binding := stun.EncodeStunRequest(stun.MsgBindingRequest, tx, nil, nil, false)
	if _, ok := buildRelayBindingSuccess(binding, key); !ok {
		t.Fatal("valid binding rejected")
	}
	if state.matchesResponse(stun.EncodeStunRequest(stun.MsgBindingSuccess, tx, nil, nil, false)) {
		t.Fatal("wrong response method")
	}
	binding[4] ^= 1
	if _, ok := buildRelayBindingSuccess(binding, key); ok {
		t.Fatal("invalid binding cookie accepted")
	}
}

func TestGroupRelayMigrationTargetFollowsAMovedRelay(t *testing.T) {
	current := &relayEndpoint{
		relayName: "fra1c01", authTokenID: 1,
		addresses: []relayAddress{{ipv4: "157.240.17.62", port: 3478}},
	}
	same := &groupCallRelay{
		TransactionID: 2, Key: []byte("key"), Tokens: [][]byte{[]byte("token")},
		Endpoints: []groupCallRelayEndpoint{{
			RelayName: "fra1c01", AuthTokenID: 1, IPv4: "157.240.17.62", Port: 3478,
		}},
	}
	if target, err := groupRelayMigrationTarget(current, same, false); err != nil || target != nil {
		t.Fatalf("unchanged relay gave target %+v, err %v", target, err)
	}
	moved := &groupCallRelay{
		TransactionID: 17, Key: []byte("key"), Tokens: [][]byte{[]byte("token")},
		Endpoints: []groupCallRelayEndpoint{{
			RelayName: "ams2c03", AuthTokenID: 1, IPv4: "31.13.64.9", Port: 3480,
		}},
	}
	target, err := groupRelayMigrationTarget(current, moved, false)
	if err != nil || target == nil || target.relayName != "ams2c03" ||
		target.addresses[0].ipv4 != "31.13.64.9" || target.addresses[0].port != 3480 {
		t.Fatalf("moved relay gave target %+v, err %v", target, err)
	}
}

func TestGroupRelayAllocateMatchesExactAddress(t *testing.T) {
	key := bytes.Repeat([]byte{0x24}, 16)
	wrong, right := bytes.Repeat([]byte{0x41}, 174), bytes.Repeat([]byte{0x42}, 174)
	state := newGroupRelayAllocateStateWithHBHFEC(nil, key, [2]uint32{})
	endpoint := &relayEndpoint{relayName: "relay", addresses: []relayAddress{{ipv4: "192.0.2.1", port: 3478}}}
	update := &groupCallRelay{TransactionID: 1, Key: key, Tokens: [][]byte{wrong, right}, Endpoints: []groupCallRelayEndpoint{
		{RelayName: "relay", TokenID: 0, IPv4: "192.0.2.2", Port: 3478},
		{RelayName: "relay", TokenID: 1, IPv4: "192.0.2.1", Port: 3478},
	}}
	tx := [12]byte{1}
	var sent []byte
	changed, err := state.ApplyWithSubscriptions(endpoint, update, 1, [9]uint32{}, 0, nil, tx, func(packet []byte) error {
		sent = bytes.Clone(packet)
		return nil
	})
	xor, _ := stun.EncodeXorRelayEndpoint("192.0.2.1", 3478)
	want := stun.BuildWasmStunAllocateRequestWithGroupSubscriptionsAndHBHFEC(tx, right, xor, [9]uint32{}, 0, [2]uint32{}, nil, key)
	if err != nil || !changed || !bytes.Equal(sent, want) || !bytes.Equal(state.Current(), want) {
		t.Fatal("allocation did not select the exact endpoint credentials")
	}
	update.TransactionID++
	update.Endpoints = update.Endpoints[:1]
	changed, err = state.ApplyWithSubscriptions(endpoint, update, 2, [9]uint32{}, 0, nil, [12]byte{2}, func([]byte) error {
		t.Fatal("submitted an allocation for a different address")
		return nil
	})
	if err == nil || changed || !bytes.Equal(state.Current(), want) || !state.needsUpdate(2, 2, nil) {
		t.Fatal("unmatched endpoint advanced committed allocation")
	}
}

func TestGroupRelayConflictingEndpointDoesNotSubmit(t *testing.T) {
	key := []byte("key")
	state := newGroupRelayAllocateStateWithHBHFEC([]byte{1}, key, [2]uint32{})
	current := &relayEndpoint{relayName: "relay", addresses: []relayAddress{{ipv4: "192.0.2.1", port: 3478}}}
	first := groupCallRelayEndpoint{RelayName: "relay", IPv4: "192.0.2.1", Port: 3478}
	second := first
	second.TokenID = 1
	update := &groupCallRelay{TransactionID: 1, Key: key, Tokens: [][]byte{[]byte("first"), []byte("second")}, Endpoints: []groupCallRelayEndpoint{first, second}}
	if _, err := groupRelayData(groupCallUpdate{Relay: update}, false); err == nil {
		t.Fatal("conflicting bootstrap snapshot accepted")
	}
	if _, err := groupRelayMigrationTarget(current, update, false); err == nil {
		t.Fatal("conflicting current snapshot accepted")
	}
	changed, err := state.ApplyWithSubscriptions(current, update, 1, [9]uint32{}, 0, nil, [12]byte{1}, func([]byte) error {
		t.Fatal("conflicting snapshot submitted")
		return nil
	})
	if err == nil || changed || !bytes.Equal(state.Current(), []byte{1}) || !state.needsUpdate(1, 1, nil) {
		t.Fatal("conflicting snapshot changed committed state")
	}
}
