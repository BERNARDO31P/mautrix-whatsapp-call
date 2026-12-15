package lksdk

import (
	"testing"

	"github.com/livekit/protocol/livekit"
)

func TestOwnerManagedRecoveryDoesNotReuseSDKTransport(t *testing.T) {
	for _, fixture := range []struct {
		name      string
		run       func(*Room)
		retryable bool
	}{
		{"socket", func(r *Room) { r.engine.OnTransportClose() }, true},
		{"ice", func(r *Room) { r.engine.handleDisconnect("ice-failed", false, nil) }, true},
		{"evicted", func(r *Room) { r.engine.OnLeave(&livekit.LeaveRequest{Action: livekit.LeaveRequest_DISCONNECT}) }, false},
		{"redirect", func(r *Room) { r.engine.OnLeave(&livekit.LeaveRequest{Action: livekit.LeaveRequest_RECONNECT}) }, false},
		{"moved", func(r *Room) { r.OnRoomMoved(nil) }, false},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			r := NewRoom(NewRoomCallback())
			before := r.engine.currentState()
			calls := 0
			var retryable bool
			retire := func(retry bool) { calls++; retryable = retry }
			p := &connParams{}
			WithOwnerManagedRecovery(retire)(p)
			r.engine.ownerManagedRecovery.Store(&p.ownerManagedRecovery)
			fixture.run(r)
			if calls != 1 || retryable != fixture.retryable || r.engine.currentState() != before {
				t.Fatalf("unexpected recovery: callbacks=%d retryable=%t state=%v", calls, retryable, r.engine.currentState())
			}
			r.engine.Close()
		})
	}
}
