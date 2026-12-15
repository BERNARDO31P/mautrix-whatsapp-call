package workeripc

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestGroupHandoverKeepsOnlyControlDuringStaging(t *testing.T) {
	var owner, pair, authority atomic.Bool
	owner.Store(true)
	pair.Store(true)
	f := newGroupHandoverFence(owner.Load, pair.Load)
	task, stop := context.WithTimeout(context.Background(), time.Minute)
	defer stop()
	if !f.ownsController() || !f.pairMedia() || f.groupMedia() || f.stage(task, func() bool { return false }) {
		t.Fatal("ownership changed before aggregate physically stopped")
	}
	if !f.stage(task, func() bool { return true }) {
		t.Fatal("guarded staging failed")
	}
	pair.Store(false)
	if !f.ownsController() || f.pairMedia() || f.groupMedia() || f.activateGroup(task, authority.Load) {
		t.Fatal("staging reported permissions other than ownership")
	}
	authority.Store(true)
	if !f.activateGroup(task, authority.Load) {
		t.Fatal("independently proven group could not activate")
	}
	stop()
	if !f.ownsController() || f.pairMedia() || !f.groupMedia() {
		t.Fatal("active group depends on its expired setup or pair")
	}
	authority.Store(false)
	if f.ownsController() || f.pairMedia() || f.groupMedia() {
		t.Fatal("stale group retained controller or media permission")
	}
	authority.Store(true)
	pair.Store(true)
	if f.ownsController() || f.pairMedia() || f.groupMedia() {
		t.Fatal("retired group resurrected")
	}
}

func TestGroupHandoverRefusesExpiredStagingAndConcurrentRetirement(t *testing.T) {
	yes := func() bool { return true }
	f := newGroupHandoverFence(yes, yes)
	if f.stage(context.Background(), yes) {
		t.Fatal("unbounded staging accepted")
	}
	f.current.Store(&groupHandoverState{phase: groupStaging, deadline: time.Now().Add(-time.Second), staging: context.Background()})
	if f.ownsController() || f.pairMedia() || f.groupMedia() || f.activateGroup(context.Background(), yes) {
		t.Fatal("expired staging retained authority")
	}
	f = newGroupHandoverFence(yes, yes)
	task, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if !f.stage(task, yes) {
		t.Fatal("staging failed")
	}
	if f.activateGroup(task, func() bool { f.retire(); return true }) || f.ownsController() {
		t.Fatal("concurrent retirement was overwritten")
	}
}

func TestGroupHandoverRetreatDoesNotReopenOriginalMedia(t *testing.T) {
	yes := func() bool { return true }
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	after, ended := context.WithTimeout(context.Background(), time.Minute)
	defer ended()
	f := newGroupHandoverFence(yes, yes)
	if !f.stage(ctx, yes) || !f.activateGroup(ctx, yes) {
		t.Fatal("initial group could not start")
	}
	var pairSeen atomic.Bool
	if !f.beginRetirement(ctx, yes, pairSeen.Load) || !f.ownsController() || f.pairMedia() || f.groupMedia() || f.stage(after, yes) {
		t.Fatal("retreat leaked media or opened a new epoch without the pair")
	}
	pairSeen.Store(true)
	if !f.retiredPair() || !f.stage(after, yes) || f.pairMedia() || f.groupMedia() {
		t.Fatal("only group staging should be eligible after retained pair proof")
	}
	if !f.activateGroup(after, yes) || !f.groupMedia() || f.pairMedia() {
		t.Fatal("authorized fresh group could not replace the retired generation")
	}
}
