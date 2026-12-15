package meowcaller

import (
	"context"
	"fmt"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
)

func incomingFrontendFixture() (*engine, *Call) {
	engine, call := testEngineWithOutgoingCall()
	engine.calls[call.ID()].direction = CallDirectionIncoming
	call.phase = CallPhaseRinging
	return engine, call
}

func waitIncomingFrontendSignal[T any](t *testing.T, signal <-chan T) T {
	t.Helper()
	select {
	case got := <-signal:
		return got
	case <-time.After(time.Second):
		t.Fatal("timed out waiting on frontend preparation fixture")
		var empty T
		return empty
	}
}

func TestIncomingFrontendUnavailableIsPassive(t *testing.T) {
	engine, call := incomingFrontendFixture()
	done := make(chan string, 1)
	call.OnEnd(func(reason string) { done <- reason })
	engine.sendCallNode = func(context.Context, waBinary.Node) error {
		t.Error("frontend failure sent a call-control stanza")
		return nil
	}
	engine.prepareIncomingFrontend(call, waBinary.Node{}, false, func(*Call) bool { return true }, func(*Call) {
		t.Error("frontend failure exposed an offer")
	}, func(context.Context) bool { return false })
	if got := waitIncomingFrontendSignal(t, done); got != "local-frontend-unavailable" {
		t.Fatalf("frontend failure = %q", got)
	}
	if engine.lookup(call.ID()) != nil || call.State() != CallPhaseEnded {
		t.Fatal("unavailable frontend left an unclaimed call")
	}
}

func TestIncomingFrontendDoesNotDelayOrderedWithdrawal(t *testing.T) {
	for _, stage := range []string{"probe", "preaccept", "disconnect"} {
		t.Run(stage, func(t *testing.T) {
			engine, call := incomingFrontendFixture()
			var probeDeadline time.Time
			entered := make(chan struct{}, 1)
			canceled := make(chan struct{}, 1)
			release := make(chan struct{})
			defer close(release)
			awaitCancel := func(ctx context.Context) {
				entered <- struct{}{}
				select {
				case <-ctx.Done():
					canceled <- struct{}{}
				case <-release:
				}
			}
			engine.sendCallNode = func(ctx context.Context, _ waBinary.Node) error {
				if stage != "preaccept" {
					t.Error("retired readiness submitted preaccept")
					return nil
				}
				deadline, _ := ctx.Deadline()
				if !deadline.Equal(probeDeadline) {
					t.Error("provider preaccept extended the preparation budget")
				}
				awaitCancel(ctx)
				return ctx.Err()
			}
			job := func() {
				engine.prepareIncomingFrontend(call, waBinary.Node{}, false, func(*Call) bool { return true }, func(*Call) {
					t.Error("withdrawn preparation exposed an offer")
				}, func(ctx context.Context) bool {
					if stage == "preaccept" {
						probeDeadline, _ = ctx.Deadline()
						return true
					}
					awaitCancel(ctx)
					return true // even a late positive cannot revive the call
				})
			}
			if !engine.callDispatch.submit(context.Background(), job) {
				t.Fatal("initial offer queue unavailable")
			}
			waitIncomingFrontendSignal(t, entered)
			if !engine.callDispatch.submit(context.Background(), func() {
				if stage == "disconnect" {
					engine.cancelIncomingFrontendWork()
					return
				}
				engine.finishCallIfCurrent(call, "remote-withdrawal")
			}) {
				t.Fatal("terminal offer queue unavailable")
			}
			waitIncomingFrontendSignal(t, canceled)
		})
	}
}

func TestIncomingFrontendPreparationBoundAndDeliveryOnce(t *testing.T) {
	engine, call := incomingFrontendFixture()
	started := make(chan struct{}, maxIncomingPreparationWorkers)
	release := make(chan struct{})
	done := make(chan string, 1)
	admitted := make(chan *Call, maxIncomingPreparationWorkers)
	calls := []*Call{call}
	for i := 1; i <= maxIncomingPreparationWorkers; i++ {
		extra := &Call{eng: engine, id: fmt.Sprintf("CID%d", i), phase: CallPhaseRinging}
		engine.calls[extra.ID()] = &engineCall{call: extra, direction: CallDirectionIncoming}
		calls = append(calls, extra)
	}
	calls[maxIncomingPreparationWorkers].OnEnd(func(reason string) { done <- reason })
	sent := make(chan struct{}, maxIncomingPreparationWorkers+1)
	engine.sendCallNode = func(context.Context, waBinary.Node) error {
		sent <- struct{}{}
		return nil
	}
	prepare := func(c *Call) {
		engine.prepareIncomingFrontend(c, waBinary.Node{}, false, func(*Call) bool { return true }, func(ready *Call) {
			admitted <- ready
		}, func(ctx context.Context) bool {
			started <- struct{}{}
			select {
			case <-release:
				return true
			case <-ctx.Done():
				return false
			}
		})
	}
	for _, c := range calls {
		prepare(c)
	}
	for range maxIncomingPreparationWorkers {
		waitIncomingFrontendSignal(t, started)
	}
	prepare(call)
	if reason := waitIncomingFrontendSignal(t, done); reason != "local-frontend-unavailable" {
		t.Fatalf("overloaded offer ended with %q", reason)
	}
	close(release)
	seen := map[*Call]bool{}
	for range maxIncomingPreparationWorkers {
		c := waitIncomingFrontendSignal(t, admitted)
		if c == calls[maxIncomingPreparationWorkers] || seen[c] {
			t.Fatal("overload or duplicate was delivered")
		}
		seen[c] = true
	}
	if len(sent) != maxIncomingPreparationWorkers {
		t.Fatalf("submitted %d preaccepts, want %d", len(sent), maxIncomingPreparationWorkers)
	}
}

func TestIncomingFrontendCallbackPanicDoesNotStrandOwner(t *testing.T) {
	for _, stage := range []string{"readiness", "delivery"} {
		t.Run(stage, func(t *testing.T) {
			engine, call := incomingFrontendFixture()
			ended := make(chan string, 1)
			call.OnEnd(func(reason string) { ended <- reason })
			sent := make(chan waBinary.Node, 2)
			engine.sendCallNode = func(_ context.Context, node waBinary.Node) error {
				sent <- node
				return nil
			}
			preaccept := waBinary.Node{Tag: "call", Content: []waBinary.Node{{Tag: "preaccept"}}}
			engine.prepareIncomingFrontend(call, preaccept, false, func(*Call) bool { return true }, func(*Call) {
				panic("synthetic delivery panic")
			}, func(context.Context) bool {
				if stage == "readiness" {
					panic("synthetic readiness panic")
				}
				return true
			})
			if reason := waitIncomingFrontendSignal(t, ended); reason != "local-frontend-unavailable" {
				t.Fatalf("unexpected terminal reason: %s", reason)
			}
			if stage == "delivery" {
				node := waitIncomingFrontendSignal(t, sent)
				if kids := node.GetChildren(); len(kids) != 1 || kids[0].Tag != "preaccept" {
					t.Fatal("expected the one successful preparation submission before delivery")
				}
			}
			if len(sent) != 0 || engine.lookup(call.ID()) != nil || call.State() != CallPhaseEnded {
				t.Fatal("callback panic sent an extra provider signal or stranded a local owner")
			}
		})
	}
}
