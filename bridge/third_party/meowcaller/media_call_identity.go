package meowcaller

import (
	"context"
	"fmt"
)

// mediaCallLocked returns only the registry entry that owns this media loop.
// The caller must hold e.mu until its reads or writes are complete.
func (e *engine) mediaCallLocked(callID string, expected *Call) *engineCall {
	current := e.calls[callID]
	if expected == nil || current == nil || current.call != expected {
		return nil
	}
	return current
}

// publishMediaSendersLocked publishes both senders only at the reconciled
// startup boundary. The caller holds e.mu; no sender has been exposed yet.
func (e *engine) publishMediaSendersLocked(ctx context.Context, callID string, owner *engineCall, snapshot *groupCallUpdate, video *videoSender, app *appDataSender) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if owner == nil || owner.call == nil || e.calls[callID] != owner || owner.call.State() == CallPhaseEnded {
		return fmt.Errorf("meowcaller: media sender owner ended")
	}
	if owner.group != (snapshot != nil) || (owner.group && owner.groupUpdate != snapshot) {
		return errGroupRelaySnapshotSuperseded
	}
	if video == nil || app == nil || owner.videoTx != nil || owner.appDataTx != nil {
		return fmt.Errorf("meowcaller: invalid or already published media senders")
	}
	video.active = owner.localVideo
	video.sendGated = owner.videoGate
	owner.videoTx = video
	owner.appDataTx = app
	return nil
}

// withdrawMediaSendersLocked must not remove a replacement owner's senders.
func (e *engine) withdrawMediaSendersLocked(callID string, owner *engineCall, video *videoSender, app *appDataSender) {
	if owner == nil || e.calls[callID] != owner {
		return
	}
	if owner.videoTx == video {
		owner.videoTx = nil
	}
	if owner.appDataTx == app {
		owner.appDataTx = nil
	}
}
