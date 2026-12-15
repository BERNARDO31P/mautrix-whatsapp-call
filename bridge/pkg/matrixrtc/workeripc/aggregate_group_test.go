//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestGroupOperatorOptionalOnlyAfterExactGroupApproval(t *testing.T) {
	r := &GoProfileRuntime{}
	allowed := true
	for _, direction := range []string{"incoming", "outgoing"} {
		request := rtcwire.Message{Type: direction, CallID: "call", LoginID: "approved", RoomID: "!room:example.org",
			SlotID: "m.call#room", GhostMXID: "@bot:example.org", BridgeBotMXID: "@bot:example.org",
			ExpectedUserMXID: "@human:example.org", ExpectedDevice: "H", Peer: "1234@g.us", GroupJID: "1234@g.us", Group: true}
		grant := GoBridgeRoomGrant{Route: requestRoute(request), Current: func() bool { return allowed }, CleanupCurrent: func() bool { return true }}
		result, e := r.makeGroupOperator(context.Background(), request, grant, nil, AdmittedGoMedia{})
		if e != nil || result != nil {
			t.Errorf("%s aggregate route was rejected or unexpectedly opted in: %v", direction, e)
		}
		allowed = false
		if _, e = r.makeGroupOperator(context.Background(), request, grant, nil, AdmittedGoMedia{}); !errors.Is(e, ErrIndependentGroupUnavailable) {
			t.Fatal("operator path widened revoked group authorization", e)
		}
		allowed = true
	}
}
