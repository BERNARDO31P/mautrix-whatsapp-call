package meowcaller

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
)

func TestNotificationPanicDoesNotStrandOrderedDrain(t *testing.T) {
	_, call := testEngineWithOutgoingCall()
	var delivered []string
	if !call.queueNotification(func() { panic("synthetic application observer panic") }) {
		t.Fatal("no notification drainer elected")
	}
	if call.queueNotification(func() { delivered = append(delivered, "queued") }) {
		t.Fatal("second drainer elected")
	}
	var escaped any
	func() {
		defer func() { escaped = recover() }()
		call.drainNotifications()
	}()
	call.enqueueNotification(func() { delivered = append(delivered, "later") })
	if escaped != nil || len(delivered) != 2 || delivered[0] != "queued" || delivered[1] != "later" {
		t.Fatalf("failed observer interrupted notification delivery: escaped=%t delivered=%v", escaped != nil, delivered)
	}
}

func TestBlockedNotificationOverflowRetiresOnlyItsOwner(t *testing.T) {
	for _, inbound := range []bool{false, true} {
		name := "outgoing"
		if inbound {
			name = "unanswered inbound"
		}
		t.Run(name, func(t *testing.T) {
			engine, call := testEngineWithOutgoingCall()
			if inbound {
				engine.calls[call.ID()].direction = CallDirectionIncoming
				call.phase = CallPhaseRinging
			}
			const otherID = "unrelated-call"
			unrelated := &Call{eng: engine, id: otherID, phase: CallPhaseActive}
			engine.calls[otherID] = &engineCall{call: unrelated}

			ended := make(chan string, 1)
			call.OnEnd(func(reason string) { ended <- reason })
			sent := make(chan string, 2)
			engine.sendCallNode = func(_ context.Context, node waBinary.Node) error {
				children := node.GetChildren()
				if len(children) != 1 {
					t.Error("malformed outgoing terminal signal")
					return nil
				}
				sent <- children[0].Tag
				return nil
			}
			entered, release, drained := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			go func() {
				call.enqueueNotification(func() { close(entered); <-release })
				close(drained)
			}()
			waitDispatch(t, entered)
			var delivered atomic.Int32
			for i := 0; i < maxPendingCallNotifications; i++ {
				if call.queueNotification(func() { delivered.Add(1) }) {
					t.Fatal("a second drainer was elected")
				}
			}
			if call.State() == CallPhaseEnded {
				t.Fatal("exact-capacity queue ended too early")
			}
			for i := 0; i < 3; i++ {
				call.queueNotification(func() { delivered.Add(1) })
			}
			if got := waitIncomingFrontendSignal(t, ended); got != "notification-backlog-overflow" {
				t.Fatalf("ended with %q", got)
			}
			if inbound {
				if len(sent) != 0 {
					t.Fatal("local notification overload declined or terminated an unanswered inbound offer")
				}
			} else if got := waitIncomingFrontendSignal(t, sent); got != "terminate" || len(sent) != 0 {
				t.Fatalf("expected exactly one terminal signal, got %q", got)
			}
			if current := engine.lookup(otherID); current == nil || current.call != unrelated {
				t.Fatal("notification overflow touched a different call")
			}
			unblock()
			waitDispatch(t, drained)
			if delivered.Load() != 0 || call.queueNotification(func() { delivered.Add(1) }) {
				t.Fatal("retired notification backlog was executed or reopened")
			}
		})
	}
}
