package meowcaller

import (
	"bytes"
	"sync"
	"testing"

	"go.mau.fi/whatsmeow/types"
)

func TestGroupStateSnapshotsOwnNestedSlicesAndRejectStaleTransactions(t *testing.T) {
	participant := types.NewJID("100", types.HiddenUserServer)
	call := &Call{}
	groupJID := types.NewJID("12345", types.GroupServer)
	state := GroupCallState{
		GroupJID:      groupJID,
		TransactionID: 2,
		Participants: []GroupCallParticipant{{
			JID: participant,
			Devices: []GroupCallDevice{{
				JID: types.NewADJID("100", 0, 1),
				PID: 7, HasPID: true,
			}},
		}},
	}
	call.setGroupState(state)

	state.Participants[0].Devices[0].PID = 99
	snapshot, ok := call.GroupState()
	if !ok || snapshot.GroupJID != groupJID || snapshot.Participants[0].Devices[0].PID != 7 {
		t.Fatalf("group snapshot aliases caller memory: %#v", snapshot)
	}
	snapshot.Participants[0].Devices[0].PID = 42
	again, _ := call.GroupState()
	if again.Participants[0].Devices[0].PID != 7 {
		t.Fatalf("group snapshot aliases stored state: %#v", again)
	}

	call.setGroupState(GroupCallState{TransactionID: 1})
	again, _ = call.GroupState()
	if again.TransactionID != 2 {
		t.Fatalf("stale transaction replaced state: %#v", again)
	}
}

func TestGroupStateVersionMatchesSnapshot(t *testing.T) {
	call := &Call{}
	if tx, revision, ok := call.GroupStateVersion(); ok || tx != 0 || revision != 0 {
		t.Fatal("direct call reported a group version")
	}
	for _, tx := range []uint32{0, 1, 2} {
		call.setGroupState(GroupCallState{TransactionID: tx})
		state, ok := call.GroupState()
		version, revision, group := call.GroupStateVersion()
		if !ok || !group || version != tx || version != state.TransactionID || revision != state.MediaRevision || revision == 0 {
			t.Fatalf("version does not match snapshot: %d/%d, %+v", version, revision, state)
		}
	}
	if allocs := testing.AllocsPerRun(100, func() { call.GroupStateVersion() }); allocs != 0 {
		t.Fatalf("metadata read allocated: %v", allocs)
	}
}

func TestGroupStateAndWaitingRoomListenersReplayCurrentSnapshots(t *testing.T) {
	call := &Call{}
	call.setGroupState(GroupCallState{TransactionID: 4})
	call.setWaitingRoomState(WaitingRoomState{
		Enabled: true, TransactionID: 8,
		Users: []WaitingRoomUser{{State: "waiting_room_joined"}},
	})

	var groupTransaction uint32
	call.OnGroupState(func(state GroupCallState) {
		groupTransaction = state.TransactionID
	})
	var waiting WaitingRoomState
	call.OnWaitingRoomState(func(state WaitingRoomState) {
		waiting = state
	})

	if groupTransaction != 4 {
		t.Fatalf("group replay transaction = %d, want 4", groupTransaction)
	}
	if waiting.TransactionID != 8 || !waiting.Enabled || len(waiting.Users) != 1 || waiting.Users[0].State != "waiting_room_joined" {
		t.Fatalf("waiting-room replay = %#v", waiting)
	}
}

func TestGroupAndWaitingRoomListenersAllowReentrantStateChanges(t *testing.T) {
	call := &Call{}
	groupTransactions := make([]uint32, 0, 2)
	call.OnGroupState(func(state GroupCallState) {
		groupTransactions = append(groupTransactions, state.TransactionID)
		if state.TransactionID == 1 {
			call.setGroupState(GroupCallState{TransactionID: 2})
		}
	})
	call.setGroupState(GroupCallState{TransactionID: 1})
	if len(groupTransactions) != 2 || groupTransactions[0] != 1 || groupTransactions[1] != 2 {
		t.Fatalf("reentrant group transactions = %v", groupTransactions)
	}

	waitingStates := make([]bool, 0, 2)
	call.OnWaitingRoomState(func(state WaitingRoomState) {
		waitingStates = append(waitingStates, state.InWaitingRoom)
		if state.InWaitingRoom {
			call.setWaitingRoomAdmission()
		}
	})
	call.setWaitingRoomState(WaitingRoomState{
		InWaitingRoom: true,
		TransactionID: 1,
	})
	if len(waitingStates) != 2 || !waitingStates[0] || waitingStates[1] {
		t.Fatalf("reentrant waiting-room states = %v", waitingStates)
	}
}

func TestGroupAndWaitingRoomNotificationOrderAndOwnership(t *testing.T) {
	call := &Call{}
	call.setGroupState(GroupCallState{TransactionID: 1})
	call.setWaitingRoomState(WaitingRoomState{TransactionID: 1, InWaitingRoom: true})
	var group, waiting []uint32
	var admissions []bool
	// Hold the notification queue open while registering and updating state.
	if !call.queueNotification(func() {}) {
		t.Fatal("expected to own notification drain")
	}
	call.OnGroupState(func(state GroupCallState) { t.Error("replaced group callback invoked") })
	call.OnWaitingRoomState(func(state WaitingRoomState) { t.Error("replaced waiting callback invoked") })
	call.OnGroupState(func(state GroupCallState) { group = append(group, state.TransactionID) })
	call.OnWaitingRoomState(func(state WaitingRoomState) {
		waiting = append(waiting, state.TransactionID)
		admissions = append(admissions, state.InWaitingRoom)
		if len(state.Users) != 0 {
			state.Users[0].State = "modified by callback"
		}
	})
	var wg sync.WaitGroup
	for i := uint32(2); i <= 128; i++ {
		wg.Add(1)
		go func(tx uint32) {
			defer wg.Done()
			call.setGroupState(GroupCallState{TransactionID: tx})
			call.setWaitingRoomState(WaitingRoomState{TransactionID: tx, InWaitingRoom: true, Users: []WaitingRoomUser{{State: "waiting"}}})
		}(i)
	}
	wg.Wait()
	call.setWaitingRoomAdmission()
	call.drainNotifications()
	if len(waiting) < 3 || len(admissions) != len(waiting) {
		t.Fatalf("missing waiting room notifications: %v %v", waiting, admissions)
	}
	for _, values := range [][]uint32{group, waiting[:len(waiting)-1]} {
		if len(values) < 2 || values[0] != 1 || values[len(values)-1] != 128 {
			t.Fatalf("missing replay or latest state: %v", values)
		}
		for i := 1; i < len(values); i++ {
			if values[i] <= values[i-1] {
				t.Fatalf("out-of-order transaction notifications: %v", values)
			}
		}
	}
	if waiting[len(waiting)-1] != 128 || !admissions[0] || admissions[len(admissions)-1] {
		t.Fatalf("incorrect admission ordering: %v %v", waiting, admissions)
	}
	state, ok := call.WaitingRoomState()
	if !ok || state.InWaitingRoom || len(state.Users) != 1 || state.Users[0].State != "waiting" {
		t.Fatalf("callback modified stored waiting room: %#v", state)
	}
}

func TestAuthoritativeTransactionZeroReplacesSeededGroupState(t *testing.T) {
	call := &Call{
		groupState: &GroupCallState{
			Participants: []GroupCallParticipant{{State: "selected"}},
		},
	}
	call.setGroupState(GroupCallState{
		Participants: []GroupCallParticipant{{State: "connected"}},
	})
	state, ok := call.GroupState()
	if !ok || len(state.Participants) != 1 || state.Participants[0].State != "connected" {
		t.Fatalf("transaction-zero authoritative state = %#v", state)
	}
}

func TestHandAndScreenShareStateUpdatesPublicSnapshots(t *testing.T) {
	participant := types.NewJID("200", types.HiddenUserServer)
	call := &Call{
		groupState: &GroupCallState{
			TransactionID: 1,
			Participants:  []GroupCallParticipant{{JID: participant, State: "connected"}},
		},
	}
	var hand HandRaiseState
	var screen ScreenShareState
	call.OnHandRaise(func(state HandRaiseState) { hand = state })
	call.OnScreenShare(func(state ScreenShareState) { screen = state })

	call.dispatchHandRaise(HandRaiseState{Participant: participant, Raised: true})
	call.dispatchScreenShare(ScreenShareState{
		Participant: participant, Active: true, Version: 2,
		ScreenShareID: 1, HasScreenShareID: true,
	})

	group, _ := call.GroupState()
	if !group.Participants[0].HandRaised || !hand.Raised {
		t.Fatalf("hand state not reflected in roster: %#v, %#v", group, hand)
	}
	shares := call.ScreenShares()
	if len(shares) != 1 || shares[0].Participant != participant ||
		shares[0].ScreenShareID != 1 || screen.Version != 2 {
		t.Fatalf("screen-share state = %#v, callback = %#v", shares, screen)
	}

	call.dispatchScreenShare(ScreenShareState{Participant: participant})
	if shares = call.ScreenShares(); len(shares) != 0 {
		t.Fatalf("stopped screen share remained active: %#v", shares)
	}
}

func TestParticipantVideoFrameCallbackOwnsAccessUnit(t *testing.T) {
	call := &Call{}
	var got ParticipantVideoFrame
	call.OnParticipantVideoFrame(func(frame ParticipantVideoFrame) {
		got = frame
	})
	accessUnit := []byte{0, 0, 0, 1, 0x65, 1}
	want := ParticipantVideoFrame{
		ParticipantID: "300:4@lid",
		Sender:        types.NewJID("300", types.HiddenUserServer),
		Device:        types.NewADJID("300", 0, 4),
		PID:           9,
		HasPID:        true,
		SSRC:          0x12345678,
		Orientation:   3,
		AccessUnit:    accessUnit,
	}
	if !call.dispatchParticipantVideoFrame(want) {
		t.Fatal("participant video callback was not dispatched")
	}
	accessUnit[4] = 0
	if !bytes.Equal(got.AccessUnit, []byte{0, 0, 0, 1, 0x65, 1}) {
		t.Fatalf("participant frame aliases media buffer: %x", got.AccessUnit)
	}
	if got.ParticipantID != want.ParticipantID || got.Sender != want.Sender || got.Device != want.Device ||
		got.PID != want.PID || got.HasPID != want.HasPID || got.SSRC != want.SSRC || got.Orientation != want.Orientation {
		t.Fatalf("participant frame metadata = %#v, want %#v", got, want)
	}
}

func TestCallLinkTokenNormalizationAndPublicURL(t *testing.T) {
	token, err := normalizeCallLinkToken("https://call.whatsapp.com/video/TOKEN")
	if err != nil || token != "TOKEN" {
		t.Fatalf("normalize URL = (%q, %v)", token, err)
	}
	link := publicCallLink(token, callLinkMediaVideo)
	if link.URL != "https://call.whatsapp.com/video/TOKEN" || !link.Video {
		t.Fatalf("public link = %#v", link)
	}
	for _, invalid := range []string{"", "audio/TOKEN", "http://call.whatsapp.com/audio/TOKEN"} {
		if _, err = normalizeCallLinkToken(invalid); err == nil {
			t.Fatalf("accepted invalid call link %q", invalid)
		}
	}
}

func TestRemoteGroupCallTargetsExcludeSelfAndAliases(t *testing.T) {
	self := types.NewJID("1", types.HiddenUserServer)
	first := types.NewJID("2", types.HiddenUserServer)
	firstPN := types.NewJID("22", types.DefaultUserServer)
	second := types.NewJID("3", types.HiddenUserServer)
	phoneOnly := types.NewJID("4", types.DefaultUserServer)
	got := remoteGroupCallTargets(
		[]types.GroupParticipant{
			{JID: self, LID: self},
			{JID: first, LID: first, PhoneNumber: firstPN},
			{JID: firstPN, LID: first, PhoneNumber: firstPN},
			{JID: second, LID: second},
			{PhoneNumber: phoneOnly},
		},
		[]types.JID{self},
	)
	if len(got) != 3 ||
		got[0] != first.String() ||
		got[1] != second.String() ||
		got[2] != phoneOnly.String() {
		t.Fatalf("remote targets = %v", got)
	}
}

func TestWaitingRoomPhaseTransitions(t *testing.T) {
	session := NewOutgoingSession(
		"CALL",
		types.NewJID("2", types.HiddenUserServer),
		types.NewJID("1", types.HiddenUserServer),
	)
	if !session.TransitionTo(CallPhaseCalling) ||
		!session.TransitionTo(CallPhaseWaitingRoom) ||
		!session.TransitionTo(CallPhaseConnecting) {
		t.Fatalf("waiting-room transition stopped at %v", session.Phase())
	}
}

func TestScreenShareDeviceBindingSurvivesOnlyExactRosterPresence(t *testing.T) {
	participant := types.NewJID("200", types.HiddenUserServer)
	a, b := participant, participant
	a.Device, b.Device = 1, 2
	roster := GroupCallState{TransactionID: 1, Participants: []GroupCallParticipant{{
		JID: participant, State: "connected", Devices: []GroupCallDevice{
			{JID: a, PID: 4, HasPID: true}, {JID: b, PID: 5, HasPID: true},
		},
	}}}
	call := &Call{groupState: &roster}
	start := ScreenShareState{Participant: participant, Active: true, Version: 2, ScreenShareID: 9, HasScreenShareID: true}
	if !call.dispatchScreenShareAt(start, 1) {
		t.Fatal("bare control rejected")
	}
	_, roles, _ := call.GroupVideoRoles()
	if roles[a.String()].ScreenShare || roles[b.String()].ScreenShare {
		t.Fatal("ambiguous bare control attributed")
	}
	oldRole := roles[b.String()]
	start.Device = b
	if !call.dispatchScreenShareAt(start, 1) {
		t.Fatal("explicit control rejected")
	}
	_, roles, _ = call.GroupVideoRoles()
	if roles[a.String()].ScreenShare || !roles[b.String()].ScreenShare {
		t.Fatal("screen role not bound to exact device")
	}
	if call.GroupVideoRoleCurrent(1, participant, b, 5, oldRole) ||
		!call.GroupVideoRoleCurrent(1, participant, b, 5, roles[b.String()]) ||
		call.GroupVideoRoleCurrent(1, participant, a, 4, roles[b.String()]) {
		t.Fatal("wire role fence did not reject the replaced role or wrong device")
	}
	if call.dispatchScreenShareAt(ScreenShareState{Participant: participant, Device: a}, 1) {
		t.Fatal("wrong device retired share")
	}
	next := cloneGroupCallState(roster)
	next.TransactionID = 2
	next.Participants[0].Devices[1].PID = 6
	call.setGroupState(next)
	_, roles, _ = call.GroupVideoRoles()
	if len(call.ScreenShares()) != 0 || roles[b.String()].ScreenShare {
		t.Fatal("changed PID inherited screen share")
	}
}
