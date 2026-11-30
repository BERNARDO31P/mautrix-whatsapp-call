package connector

import (
	"testing"
	"time"
)

func TestForegroundContactPresence(t *testing.T) {
	now := time.Unix(100000, 0)
	scope := contactPresenceScope{"@owner:example.org", "login-1", "@ghost:example.org"}
	other := scope
	other.login = "login-2"
	var first, second liveContactPresence
	req := first.begin("123@s.whatsapp.net", scope, 1, 0, now)
	if req == nil || first.begin("456@s.whatsapp.net", scope, 1, 0, now) != nil {
		t.Fatal("foreground requests must be serialized")
	}
	secondReq := second.begin("123@s.whatsapp.net", other, 1, 0, now)
	if secondReq == nil {
		t.Fatal("independent account cannot start")
	}
	first.observe("456@s.whatsapp.net", 1, true, time.Time{}, now)
	first.observe(req.peer, 2, true, time.Time{}, now)
	first.observe(req.peer, 1, true, time.Time{}, now.Add(-time.Second))
	if first.project(req, scope, 1, now) != nil {
		t.Fatal("unrelated observation accepted")
	}
	first.observe(req.peer, 1, false, now.Add(-time.Minute), now)
	got := first.project(req, scope, 1, now.Add(time.Second))
	if got == nil || got.Content.Presence != "offline" || got.Content.LastActiveAgo == nil || *got.Content.LastActiveAgo != 61000 {
		t.Fatalf("wrong last seen: %+v", got)
	}
	if first.project(req, other, 1, now) != nil || second.project(secondReq, other, 1, now) != nil {
		t.Fatal("account isolation failed")
	}
	first.observe(req.peer, 1, false, time.Time{}, now.Add(2*time.Second))
	first.observe(req.peer, 1, false, now.Add(-time.Minute), now.Add(time.Second))
	got = first.project(req, scope, 1, now.Add(2*time.Second))
	if got == nil || got.Content.LastActiveAgo != nil {
		t.Fatal("redacted timestamp reappeared")
	}
	first.observe(req.peer, 1, true, now.Add(-time.Minute), now.Add(3*time.Second))
	got = first.project(req, scope, 1, now.Add(3*time.Second))
	if got == nil || got.Content.Presence != "online" || got.Content.LastActiveAgo != nil {
		t.Fatal("online incorrectly includes historical timestamp")
	}
	if first.project(req, scope, 2, now.Add(3*time.Second)) != nil || first.project(req, scope, 1, now.Add(contactPresenceRequestTimeout)) != nil {
		t.Fatal("expired or disconnected observation survived")
	}
	first.observe(req.peer, 1, false, now.Add(-time.Minute), now.Add(4*time.Second))
	if first.project(req, scope, 1, now.Add(4*time.Second)) != nil {
		t.Fatal("expired foreground observation revived after clock rollback")
	}
	first.reset()
	select {
	case <-req.closed:
	default:
		t.Fatal("reset did not wake waiter")
	}
	if first.project(req, scope, 1, now.Add(3*time.Second)) != nil || first.begin(req.peer, scope, 2, 1, now.Add(4*time.Second)) != nil {
		t.Fatal("reset bypassed rate limit or left observation")
	}
	if first.begin(req.peer, scope, 2, 0, now.Add(contactPresenceRequestSpacing)) != nil {
		t.Fatal("authorization obtained before policy revocation survived")
	}
	newer := first.begin(req.peer, scope, 2, first.policyRevision(), now.Add(contactPresenceRequestSpacing))
	if newer == nil {
		t.Fatal("rate limit did not expire")
	}
	first.finish(req)
	first.observe(req.peer, 1, true, time.Time{}, now.Add(contactPresenceRequestSpacing))
	if first.project(newer, scope, 2, now.Add(contactPresenceRequestSpacing)) != nil {
		t.Fatal("old connection accepted")
	}
	first.finish(newer)
	second.finish(secondReq)

	// A timestamp near the exact wire-age boundary must not reappear if
	// an intervening projection discovers that it is no longer representable.
	var edge liveContactPresence
	seen := time.Unix(1, 0)
	boundary := time.Unix(1+maxMatrixPresenceAgeMillis/1000, (maxMatrixPresenceAgeMillis%1000)*int64(time.Millisecond))
	start := boundary.Add(-time.Second)
	edgeReq := edge.begin(req.peer, scope, 1, 0, start)
	if edgeReq == nil {
		t.Fatal("edge request did not start")
	}
	edge.observe(req.peer, 1, false, seen, start)
	if got := edge.project(edgeReq, scope, 1, boundary); got == nil || got.Content.LastActiveAgo == nil || *got.Content.LastActiveAgo != maxMatrixPresenceAgeMillis {
		t.Fatal("valid boundary age was omitted")
	}
	if got := edge.project(edgeReq, scope, 1, boundary.Add(time.Millisecond)); got == nil || got.Content.LastActiveAgo != nil {
		t.Fatal("unrepresentable age was published")
	}
	if got := edge.project(edgeReq, scope, 1, boundary); got == nil || got.Content.LastActiveAgo != nil {
		t.Fatal("unrepresentable age returned after clock rollback")
	}
	edge.finish(edgeReq)
}
