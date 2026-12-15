package meowcaller

import (
	"context"
	"maps"

	"go.mau.fi/whatsmeow/types"
)

type groupEpochRecipient struct {
	user types.JID
	pid  uint32
}

// groupEpochFanoutRoute binds preparation, network submission and local commit
// to the same provider transaction and selected endpoint set. A same-numbered
// roster can complete additional endpoint data without changing its number.
type groupEpochFanoutRoute struct {
	callID      string
	transaction uint32
	creator     types.JID
	group       types.JID
	self        types.JID
	devices     map[types.JID]groupEpochRecipient
}

func newGroupEpochFanoutRoute(update groupCallUpdate, self types.JID) (groupEpochFanoutRoute, bool) {
	route := groupEpochFanoutRoute{
		callID: update.CallID, transaction: update.TransactionID, creator: update.CallCreator,
		group: update.GroupJID, self: self, devices: make(map[types.JID]groupEpochRecipient),
	}
	if route.callID == "" || route.transaction == 0 || route.creator.IsEmpty() || self.IsEmpty() || !update.RekeyRequested {
		return route, false
	}
	pids := make(map[uint32]struct{})
	for _, participant := range update.Participants {
		if participant.State != "connected" {
			continue
		}
		if participant.JID.IsEmpty() || len(participant.Devices) == 0 {
			return route, false
		}
		for _, device := range participant.Devices {
			if device.JID.IsEmpty() || !device.HasPID {
				return route, false
			}
			_, duplicateDevice := route.devices[device.JID]
			_, duplicatePID := pids[device.PID]
			if duplicateDevice || duplicatePID {
				return route, false
			}
			route.devices[device.JID] = groupEpochRecipient{participant.JID.ToNonAD(), device.PID}
			pids[device.PID] = struct{}{}
		}
	}
	_, own := route.devices[self]
	return route, own && len(route.devices) > 1
}

// Caller holds engine.mu. In particular, the final route comparison and
// installing the local epoch are one engine-owned operation.
func (route groupEpochFanoutRoute) matches(m *engineCall) bool {
	if !groupLocalRekeyAllowed(m, route.transaction) || m.call.ID() != route.callID ||
		(m.linkCall && !m.linkAdmitted) || m.inviteSelfDevice.JID != route.self {
		return false
	}
	current, ok := newGroupEpochFanoutRoute(*m.groupUpdate, route.self)
	return ok && current.callID == route.callID && current.creator == route.creator &&
		current.group == route.group && maps.Equal(current.devices, route.devices)
}

// The retry budget is deliberately only for preparation. Submission has no
// idempotency or remote install acknowledgement in the pinned provider API.
func retryGroupEpochPreparation(ctx context.Context, attempt func(beforeSend func()) error) error {
	var err error
	for i := 0; i < 2; i++ {
		if e := ctx.Err(); e != nil {
			return e
		}
		attemptedSubmission := false
		err = attempt(func() { attemptedSubmission = true })
		if err == nil || attemptedSubmission {
			return err
		}
	}
	return err
}

// enqueueGroupRekey keeps encryption and writes off the ordered provider
// control queue, where a withdrawal or newer roster must still be processed.
// At most one transaction is executing and one newer transaction is pending
// for this exact call. A moved or ended owner cannot retain transport work.
func (e *engine) enqueueGroupRekey(
	callID string, transaction uint32, owner *engineCall,
	run func(context.Context, string, uint32, *engineCall),
) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if owner == nil || e.calls[callID] != owner || owner.groupUpdate == nil ||
		owner.groupUpdate.TransactionID != transaction {
		return
	}
	if owner.groupRekeyActiveTx != 0 && owner.groupRekeyActiveTx != transaction && owner.groupRekeyCancel != nil {
		owner.groupRekeyCancel()
	}
	if !groupLocalRekeyAllowed(owner, transaction) || transaction == owner.groupRekeyActiveTx {
		return
	}
	owner.groupRekeyQueuedTx = transaction
	if !owner.groupRekeyRunning {
		owner.groupRekeyRunning = true
		go e.drainGroupRekeys(callID, owner, run)
	}
}

func (e *engine) drainGroupRekeys(
	callID string, owner *engineCall,
	run func(context.Context, string, uint32, *engineCall),
) {
	for {
		e.mu.Lock()
		tx := owner.groupRekeyQueuedTx
		owner.groupRekeyQueuedTx = 0
		if tx == 0 || e.calls[callID] != owner || !groupLocalRekeyAllowed(owner, tx) {
			owner.groupRekeyRunning = false
			e.mu.Unlock()
			return
		}
		ctx, cancel := context.WithCancel(context.Background())
		owner.groupRekeyActiveTx, owner.groupRekeyCancel = tx, cancel
		e.mu.Unlock()
		run(ctx, callID, tx, owner)
		cancel()
		e.mu.Lock()
		owner.groupRekeyActiveTx, owner.groupRekeyCancel = 0, nil
		e.mu.Unlock()
	}
}
