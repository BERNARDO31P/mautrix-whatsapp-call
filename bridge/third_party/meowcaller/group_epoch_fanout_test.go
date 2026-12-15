package meowcaller

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
)

func TestGroupEpochFanoutCommitBoundary(t *testing.T) {
	failure := errors.New("send failed")
	secondFailure := errors.New("another send failed")
	commitFailure := errors.New("commit failed")
	for _, tc := range []struct {
		name                string
		count               int
		failures            map[int]error
		cancelBefore        bool
		cancelAfter         int
		commitError         error
		expectedError       error
		expectedSecondError error
		sends               int
		commits             int
	}{
		{name: "all submitted", count: 3, cancelAfter: -1, sends: 3, commits: 1},
		{name: "first failed", count: 3, cancelAfter: -1, failures: map[int]error{0: failure}, expectedError: failure, sends: 3},
		{name: "last failed", count: 3, cancelAfter: -1, failures: map[int]error{2: failure}, expectedError: failure, sends: 3},
		{name: "multiple failures", count: 3, cancelAfter: -1, failures: map[int]error{0: failure, 2: secondFailure}, expectedError: failure, expectedSecondError: secondFailure, sends: 3},
		{name: "already canceled", count: 3, cancelBefore: true, cancelAfter: -1, expectedError: context.Canceled},
		{name: "canceled midway", count: 3, cancelAfter: 0, expectedError: context.Canceled, sends: 1},
		{name: "canceled at final submission", count: 3, cancelAfter: 2, expectedError: context.Canceled, sends: 3},
		{name: "commit failed", count: 3, cancelAfter: -1, commitError: commitFailure, expectedError: commitFailure, sends: 3, commits: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancelBefore {
				cancel()
			}
			sends, commits := 0, 0
			err := completeGroupEpochFanout(ctx, tc.count, func(i int) error {
				if i != sends {
					t.Fatalf("submission order: got %d, want %d", i, sends)
				}
				sends++
				if i == tc.cancelAfter {
					cancel()
				}
				return tc.failures[i]
			}, func() error {
				commits++
				if sends != tc.count {
					t.Fatal("commit preceded last submission")
				}
				return tc.commitError
			})
			if !errors.Is(err, tc.expectedError) || (tc.expectedSecondError != nil && !errors.Is(err, tc.expectedSecondError)) {
				t.Fatalf("unexpected result: %v", err)
			}
			if sends != tc.sends || commits != tc.commits {
				t.Fatalf("sends=%d commits=%d, want %d/%d", sends, commits, tc.sends, tc.commits)
			}
		})
	}
}

func TestGroupEpochFanoutEmptyRejectsCommit(t *testing.T) {
	err := completeGroupEpochFanout(context.Background(), 0, func(int) error {
		t.Fatal("empty fanout sent a node")
		return nil
	}, func() error {
		t.Fatal("empty fanout committed")
		return nil
	})
	if err == nil {
		t.Fatal("empty fanout accepted")
	}
}

func TestGroupEpochRetryOnlyBeforeAnySubmission(t *testing.T) {
	temporary := errors.New("preparation failure")
	ambiguous := errors.New("transport outcome unknown")
	for _, tc := range []struct {
		name        string
		first, want error
		attempted   bool
		cancel      bool
		attempts    int
	}{
		{name: "temporary local preparation", first: temporary, attempts: 2},
		{name: "ambiguous write", first: ambiguous, want: ambiguous, attempted: true, attempts: 1},
		{name: "cancellation precludes retry", first: temporary, want: context.Canceled, cancel: true, attempts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			attempts := 0
			got := retryGroupEpochPreparation(ctx, func(beforeSend func()) error {
				attempts++
				if attempts == 1 {
					if tc.attempted {
						beforeSend()
					}
					if tc.cancel {
						cancel()
					}
					return tc.first
				}
				beforeSend()
				return nil
			})
			if !errors.Is(got, tc.want) || attempts != tc.attempts {
				t.Fatalf("got err=%v attempts=%d; want %v / %d", got, attempts, tc.want, tc.attempts)
			}
		})
	}
}

func TestGroupEpochCommitRevalidatesSameTransactionDeviceBindings(t *testing.T) {
	e, call, creator := testGroupEngine("GROUP")
	initial := sameTransactionJoinRoster(creator, true)
	self := initial.Participants[0].Devices[0].JID
	m := e.calls[call.ID()]
	m.inviteSelfDevice.JID = self
	m.groupUpdate = &initial
	plan, ok := newGroupEpochFanoutRoute(initial, self)
	if !ok || !plan.matches(m) {
		t.Fatal("complete provider route was not usable")
	}
	different := cloneGroupCallUpdate(initial)
	different.Participants[1].Devices[0].PID++
	m.groupUpdate = &different
	if plan.matches(m) || e.installGroupEpoch(context.Background(), call.ID(), 4, make([]byte, 32), m, self, nil, nil, &plan) == nil {
		t.Fatal("same-transaction recipient binding change bypassed commit guard")
	}
	if m.hasGroupEpoch {
		t.Fatal("stale fanout installed its local epoch")
	}
	m.groupUpdate = &initial
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := e.installGroupEpoch(cancelled, call.ID(), 4, make([]byte, 32), m, self, nil, nil, &plan); !errors.Is(err, context.Canceled) || m.hasGroupEpoch {
		t.Fatalf("cancelled fanout installed local keys: %v", err)
	}
	if err := e.installGroupEpoch(context.Background(), call.ID(), 4, make([]byte, 32), m, self, nil, nil, &plan); err != nil || !m.hasGroupEpoch {
		t.Fatalf("current exact recipient route could not install: %v", err)
	}
}

func TestGroupEpochRouteRejectsIncompleteOrDuplicatedBindings(t *testing.T) {
	_, _, creator := testGroupEngine("GROUP")
	initial := sameTransactionJoinRoster(creator, true)
	self := initial.Participants[0].Devices[0].JID
	for _, tc := range []struct {
		name   string
		change func(*groupCallUpdate)
	}{
		{"no local selected endpoint", func(u *groupCallUpdate) { u.Participants = u.Participants[1:] }},
		{"connected participant has no devices", func(u *groupCallUpdate) { u.Participants[1].Devices = nil }},
		{"unselected device", func(u *groupCallUpdate) { u.Participants[1].Devices[0].HasPID = false }},
		{"duplicate device", func(u *groupCallUpdate) { u.Participants[1].Devices[0].JID = self }},
		{"duplicate PID", func(u *groupCallUpdate) { u.Participants[1].Devices[0].PID = u.Participants[0].Devices[0].PID }},
		{"missing distributor", func(u *groupCallUpdate) { u.CallCreator = types.EmptyJID }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			update := cloneGroupCallUpdate(initial)
			tc.change(&update)
			if _, ok := newGroupEpochFanoutRoute(update, self); ok {
				t.Fatal("incomplete or ambiguous route permitted")
			}
		})
	}
}

func TestGroupRekeyWorkerRetiresOldTransactionAndCoalescesLatest(t *testing.T) {
	e, call, creator := testGroupEngine("GROUP")
	m := e.calls[call.ID()]
	roster := sameTransactionJoinRoster(creator, true)
	m.groupUpdate = &roster
	type job struct {
		ctx context.Context
		tx  uint32
	}
	entered := make(chan job, 4)
	deferFirst := make(chan struct{})
	defer func() {
		select {
		case <-deferFirst:
		default:
			close(deferFirst)
		}
	}()
	run := func(ctx context.Context, callID string, tx uint32, owner *engineCall) {
		if callID != call.ID() || owner != m {
			t.Error("group rekey worker changed owner")
		}
		entered <- job{ctx, tx}
		<-ctx.Done()
		if tx == 4 {
			<-deferFirst // simulate legacy transport finishing its in-flight write
		}
	}
	take := func(expected uint32) job {
		t.Helper()
		select {
		case got := <-entered:
			if got.tx != expected {
				t.Fatalf("transaction=%d, want %d", got.tx, expected)
			}
			return got
		case <-time.After(time.Second):
			t.Fatalf("transaction %d did not enter worker", expected)
			return job{}
		}
	}
	e.enqueueGroupRekey(call.ID(), 4, m, run)
	first := take(4)
	for _, tx := range []uint32{5, 6} {
		e.mu.Lock()
		current := cloneGroupCallUpdate(roster)
		current.TransactionID = tx
		m.groupUpdate = &current
		e.mu.Unlock()
		e.enqueueGroupRekey(call.ID(), tx, m, run)
	}
	select {
	case <-first.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("new roster did not cancel old group fanout")
	}
	select {
	case extra := <-entered:
		t.Fatalf("second fanout overlapped retiring transaction: %d", extra.tx)
	default:
	}
	close(deferFirst)
	last := take(6)
	if !e.finishCallMatching(call.ID(), "test", false, call) {
		t.Fatal("group call did not retire")
	}
	select {
	case <-last.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("terminating the call did not cancel the group fanout")
	}
}
