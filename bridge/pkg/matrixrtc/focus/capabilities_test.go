package focus

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
)

func TestCapabilityNamesAndLocalTransportStayIndependent(t *testing.T) {
	seen := 0
	a := authForTest(t, func(req *http.Request) (*http.Response, error) {
		seen++
		if req.URL.Host != hsHost || req.Header.Get("Authorization") != "Bearer "+clientBearer {
			t.Fatal("Matrix discovery sent a bearer to the wrong origin")
		}
		switch req.URL.Path {
		case "/_matrix/client/versions":
			return mockReply(200, `{"versions":["v1.17"],"unstable_features":{"org.matrix.msc4143.stable":true,"org.matrix.msc4354":true,"org.matrix.msc4195.stable":false}}`), nil
		case "/_matrix/client/v1/rtc/transports":
			return mockReply(200, fmt.Sprintf(`{"transports":[{"type":"m.livekit","url":"wss://elsewhere.test/livekit/sfu","server_name":"elsewhere.test"},{"type":"m.livekit","url":%q,"server_name":%q}]}`, sfuURL, focusHost)), nil
		default:
			t.Fatalf("unexpected endpoint %q", req.URL.Path)
		}
		return nil, nil
	})
	current := func() bool { return true }
	c, e := a.ReadRTCCapabilities(context.Background(), current)
	if e != nil || !c.ModernMembership || !c.StickyEvents || !c.StableMemberType || c.Features.StableMSC4195 || c.DelayedEvents {
		t.Fatal(c, e)
	}
	f, policy, e := a.DiscoverRTCTransport(context.Background(), MSC4195, current)
	if e != nil || f.URL != sfuURL || seen != 2 {
		t.Fatal(f, seen, e)
	}
	good := json.RawMessage(fmt.Sprintf(`{"type":"livekit","url":%q,"livekit_service_url":%q,"server_name":%q}`, sfuURL, tokenURL, focusHost))
	allowed, e := policy.ResolvePeerLiveKit([]json.RawMessage{good}, "@user:other.test")
	if e != nil || !allowed.Modern || !allowed.Legacy || allowed.ModernTarget.URL != sfuURL || allowed.LegacyTarget.URL != tokenURL {
		t.Fatal(allowed, e)
	}
	foreign := json.RawMessage(fmt.Sprintf(`{"type":"livekit","url":"wss://evil.test/livekit/sfu","livekit_service_url":%q,"server_name":%q}`, tokenURL, focusHost))
	if _, e = policy.ResolvePeerLiveKit([]json.RawMessage{foreign, good}, "@user:other.test"); e == nil {
		t.Fatal("foreign selected route silently fell back to a different identity")
	}
	if _, _, e = a.DiscoverRTCTransport(context.Background(), MSC4195, func() bool { return false }); e == nil || seen != 2 {
		t.Fatal("retired policy triggered network I/O")
	}
}
