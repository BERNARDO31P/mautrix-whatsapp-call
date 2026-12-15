package meowcaller

import (
	"context"

	waBinary "go.mau.fi/whatsmeow/binary"
)

const maxIncomingPreparationWorkers = 4

// Preparing the frontend and sending preaccept may both block. Once the offer
// and its initial group update have been recorded in order, let terminal
// stanzas pass while this exact owner waits on a configured frontend.
func (e *engine) prepareIncomingFrontend(call *Call, node waBinary.Node, group bool,
	admit func(*Call) bool, deliver func(*Call), ready func(context.Context) bool,
) {
	if ready == nil {
		e.completeIncomingPreaccept(context.Background(), call, node, group, deliver)
		return
	}
	e.mu.Lock()
	owner := e.calls[call.ID()]
	if !matchingIncomingPreparation(owner, call) || owner.incomingFrontendCancel != nil ||
		owner.incomingPreacceptAttempted || owner.incomingDelivered {
		e.mu.Unlock()
		return
	}
	if e.incomingPreparationWorkers >= maxIncomingPreparationWorkers {
		e.mu.Unlock()
		call.DismissUnanswered()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), incomingPreparationBudget)
	owner.incomingFrontendCancel = cancel
	e.incomingPreparationWorkers++
	e.mu.Unlock()

	go func() {
		defer func() {
			cancel()
			e.mu.Lock()
			owner.incomingFrontendCancel = nil
			e.incomingPreparationWorkers--
			e.mu.Unlock()
		}()
		// This worker no longer runs under the provider dispatcher's
		// recovery boundary. A frontend panic is a local failure, not
		// a reason to terminate the bridge or send a remote decline.
		defer func() {
			if recover() != nil {
				e.c.log.Error().Str("call_id", call.ID()).Msg("incoming call frontend panicked")
				call.DismissUnanswered()
			}
		}()
		if !ready(ctx) || ctx.Err() != nil || !e.admitIncomingPreparationWith(call, admit) {
			call.DismissUnanswered()
			return
		}
		e.completeIncomingPreaccept(ctx, call, node, group, deliver)
	}()
}

func (e *engine) cancelIncomingFrontendWork() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, owner := range e.calls {
		if owner.incomingFrontendCancel != nil {
			owner.incomingFrontendCancel()
		}
		if owner.incomingPreacceptCancel != nil {
			owner.incomingPreacceptCancel()
		}
	}
}

func (e *engine) completeIncomingPreaccept(ctx context.Context, call *Call, node waBinary.Node, group bool, deliver func(*Call)) {
	attempted, err := e.sendIncomingPreacceptContext(ctx, call, node)
	if !attempted {
		if ctx.Err() != nil {
			call.DismissUnanswered()
		}
		return
	}
	if err != nil {
		e.c.log.Warn().Err(err).Str("call_id", call.ID()).Bool("group", group).Msg("preaccept failed")
		if group {
			e.finishCallIfCurrent(call, "group-preaccept-send-failed")
			return
		}
	} else {
		e.c.log.Info().Str("call_id", call.ID()).Bool("group", group).Msg("preaccepted (preparation; awaiting Answer/Reject)")
	}
	if ctx.Err() != nil {
		call.DismissUnanswered()
		return
	}
	e.deliverPreparedIncoming(call, deliver)
}
