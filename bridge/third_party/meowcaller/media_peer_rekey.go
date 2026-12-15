package meowcaller

import "errors"

var errPeerMediaOwnerRetired = errors.New("meowcaller: receive-key owner retired")

// reconcilePeerMedia applies receive keys in order for this call only. Signaling
// may select a newer peer during derivation. In that case reconcile the newest
// choice before publishing completion, even if the superseded attempt failed.
func (e *engine) reconcilePeerMedia(callID string, owner *engineCall, settledLocked func()) (string, error) {
	owner.peerRekeyMu.Lock()
	defer owner.peerRekeyMu.Unlock()
	current := func() bool {
		return e.calls[callID] == owner && owner.call != nil && !owner.peerMediaRetired && owner.call.State() != CallPhaseEnded
	}
	e.mu.Lock()
	for {
		if !current() {
			e.mu.Unlock()
			return "", errPeerMediaOwnerRetired
		}
		want, install := owner.peerLID, owner.rekeyPeer
		// Without a registry, the selected peer is the input to media startup.
		// Startup reconciles again before exposing the receive loop. A
		// retired registry is not equivalent to a pending startup.
		if want == "" || install == nil || owner.appliedPeerLID == want {
			if settledLocked != nil {
				settledLocked()
			}
			e.mu.Unlock()
			return want, nil
		}
		e.mu.Unlock()
		err := install(want)
		e.mu.Lock()
		if !current() {
			e.mu.Unlock()
			return "", errPeerMediaOwnerRetired
		}
		if err == nil {
			owner.appliedPeerLID = want
		} else if want == owner.peerLID {
			if !owner.group && owner.peerMediaFailure != nil {
				// Retire admission before cancelling. A duplicate accept
				// cannot resume a doomed media loop during its cleanup.
				owner.peerMediaRetired = true
				owner.peerMediaFailure(err)
			}
			e.mu.Unlock()
			return "", err
		}
	}
}
