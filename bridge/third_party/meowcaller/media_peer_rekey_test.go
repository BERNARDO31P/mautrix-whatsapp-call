package meowcaller

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func TestAnsweringDeviceReceiveKeysWinInFlightRelayRekey(t *testing.T) {
	e, call := testEngineWithOutgoingCall()
	m := e.calls[call.ID()]
	m.peerLID = peerJID().String()
	provisional, answerer := peerJID(), peerJID()
	provisional.Device, answerer.Device = 7, 8
	started, release, relayDone, accepted := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	var mu sync.Mutex
	var installed, atAcceptance string
	m.rekeyPeer = func(peer string) error {
		if peer == provisional.String() {
			close(started)
			<-release
		}
		mu.Lock()
		installed = peer
		mu.Unlock()
		return nil
	}
	call.OnPeerAccept(func() {
		mu.Lock()
		atAcceptance = installed
		mu.Unlock()
	})
	relay := &waBinary.Node{
		Tag: "relay", Attrs: waBinary.Attrs{"peer_pid": "2"},
		Content: []waBinary.Node{
			{Tag: "participant", Attrs: waBinary.Attrs{"pid": "2", "jid": provisional}},
		},
	}
	go func() {
		defer close(relayDone)
		e.onRelay(types.BasicCallMeta{CallID: call.ID(), From: peerJID(), CallCreator: creatorJID()}, relay)
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("relay installation did not start")
	}
	go func() {
		defer close(accepted)
		e.onAccept(&events.CallAccept{
			BasicCallMeta: types.BasicCallMeta{CallID: call.ID(), From: answerer, CallCreator: creatorJID()},
			Data:          &waBinary.Node{Tag: "accept"},
		})
	}()
	deadline := time.After(5 * time.Second)
	for {
		e.mu.Lock()
		want := m.peerLID
		e.mu.Unlock()
		if want == answerer.String() {
			break
		}
		select {
		case <-deadline:
			t.Fatal("answering device was not selected")
		case <-time.After(time.Millisecond):
		}
	}
	// Either implementation may have entered accept already. In the fixed
	// implementation it cannot record acceptance while the old install runs.
	early := call.PeerAccepted()
	releaseOnce.Do(func() { close(release) })
	for _, done := range []chan struct{}{relayDone, accepted} {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("peer reconciliation did not finish")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if early || installed != answerer.String() || atAcceptance != answerer.String() {
		t.Fatalf("early=%t installed=%q at acceptance=%q, want only %q accepted", early, installed, atAcceptance, answerer)
	}
}

func TestOutgoingAcceptanceWaitsForSuccessfulReceiveRekey(t *testing.T) {
	e, call := testEngineWithOutgoingCall()
	m := e.calls[call.ID()]
	m.peerLID = peerJID().String()
	answerer := peerJID()
	answerer.Device = 7
	attempts, notifications := 0, 0
	m.rekeyPeer = func(peer string) error {
		attempts++
		if attempts == 1 {
			return errors.New("receive keys unavailable")
		}
		if peer != answerer.String() {
			t.Fatalf("unexpected receive peer: %q", peer)
		}
		return nil
	}
	call.OnPeerAccept(func() { notifications++ })
	ev := &events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: call.ID(), From: answerer, CallCreator: creatorJID()},
		Data:          &waBinary.Node{Tag: "accept"},
	}
	e.onAccept(ev)
	if call.PeerAccepted() || notifications != 0 {
		t.Fatal("published acceptance after failed receive-key install")
	}
	e.onAccept(ev)
	if !call.PeerAccepted() || attempts != 2 || notifications != 1 {
		t.Fatalf("accepted=%t attempts=%d callbacks=%d", call.PeerAccepted(), attempts, notifications)
	}
}

func TestLatestDirectReceiveRekeyFailureNotifiesMediaOwner(t *testing.T) {
	e, call := testEngineWithOutgoingCall()
	m := e.calls[call.ID()]
	m.peerLID = peerJID().String()
	failure := errors.New("test receive-key derivation failure")
	media, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	m.peerMediaFailure = cancel
	attempts := 0
	m.rekeyPeer = func(string) error {
		attempts++
		if attempts == 1 {
			return failure
		}
		return nil
	}
	answerer := peerJID()
	answerer.Device = 7
	ev := &events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: call.ID(), From: answerer, CallCreator: creatorJID()},
		Data:          &waBinary.Node{Tag: "accept"},
	}
	e.onAccept(ev)
	e.onAccept(ev)
	if !errors.Is(context.Cause(media), failure) || call.PeerAccepted() || attempts != 1 {
		t.Fatalf("failure=%v accepted=%t attempts=%d", context.Cause(media), call.PeerAccepted(), attempts)
	}
}

func TestReplacedReceiveOwnerDoesNotPublishAcceptance(t *testing.T) {
	e, call := testEngineWithOutgoingCall()
	m := e.calls[call.ID()]
	m.peerLID = peerJID().String()
	answerer := peerJID()
	answerer.Device = 7
	replacement := &engineCall{call: &Call{phase: CallPhaseCalling}, peerLID: peerJID().String()}
	m.rekeyPeer = func(string) error {
		// Tests the unlocked registry boundary. Retirement can proceed
		// while the old media owner finishes local key derivation.
		e.mu.Lock()
		e.calls[call.ID()] = replacement
		e.mu.Unlock()
		return nil
	}
	e.onAccept(&events.CallAccept{
		BasicCallMeta: types.BasicCallMeta{CallID: call.ID(), From: answerer, CallCreator: creatorJID()},
		Data:          &waBinary.Node{Tag: "accept"},
	})
	if call.PeerAccepted() || replacement.call.PeerAccepted() || replacement.peerLID != peerJID().String() {
		t.Fatal("retired media owner published acceptance or touched replacement")
	}
}
