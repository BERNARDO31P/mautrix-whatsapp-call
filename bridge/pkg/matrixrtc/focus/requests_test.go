package focus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

const (
	hsHost       = "matrix.example.invalid"
	focusHost    = "rtc.example.invalid"
	tokenURL     = "https://" + focusHost + "/livekit/jwt"
	sfuURL       = "wss://" + focusHost + "/livekit/sfu"
	clientBearer = "synthetic-matrix-bearer"
	jwt          = "synthetic-livekit-jwt"
)

var participation = Participation{URL: sfuURL, RoomID: "!room:example.invalid", SlotID: "m.call#room", MemberID: "fresh-join"}

func authForTest(t *testing.T, f transportFunc) *Authorization {
	t.Helper()
	p, err := NewLocalPolicy(focusHost)
	if err != nil {
		t.Fatal(err)
	}
	a, err := NewAuthorization("https://"+hsHost, clientBearer, p, f)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func mockReply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), ContentLength: -1}
}

func requireRequest(t *testing.T, req *http.Request, verb, host, path, bearer string) map[string]json.RawMessage {
	t.Helper()
	if req.Method != verb || req.URL.Scheme != "https" || req.URL.Host != host || req.URL.Path != path || req.Header.Get("Authorization") != bearer || req.GetBody != nil {
		t.Fatalf("unexpected HTTP envelope %s %s, bearer present=%v, retry body present=%v", req.Method, req.URL, req.Header.Get("Authorization") != "", req.GetBody != nil)
	}
	data := map[string]json.RawMessage{}
	if err := json.NewDecoder(req.Body).Decode(&data); err != nil {
		t.Fatal(err)
	}
	return data
}

func TestLegacyTokenUsesOpenIDOnlyAndPinsTheReturnedSFU(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		t.Run(fmt.Sprint(accepted), func(t *testing.T) {
			var requests int
			a := authForTest(t, func(req *http.Request) (*http.Response, error) {
				requests++
				switch requests {
				case 1:
					body := requireRequest(t, req, "POST", hsHost, "/_matrix/client/v3/user/@alice:example.invalid/openid/request_token", "Bearer "+clientBearer)
					if len(body) != 0 {
						t.Fatal("unexpected OpenID request body")
					}
					return mockReply(200, `{"access_token":"synthetic-openid","token_type":"Bearer","matrix_server_name":"example.invalid","expires_in":60}`), nil
				case 2:
					body := requireRequest(t, req, "POST", focusHost, "/livekit/jwt/sfu/get", "")
					if len(body) != 3 || string(body["room"]) != `"!room:example.invalid"` || string(body["device_id"]) != `"DEVICE"` || !strings.Contains(string(body["openid_token"]), "synthetic-openid") {
						t.Fatal("legacy flow changed room or used a different identity shape")
					}
					returned := sfuURL
					if !accepted {
						returned = "wss://other.example.invalid/livekit/sfu"
					}
					return mockReply(200, `{"url":"`+returned+`","jwt":"`+jwt+`"}`), nil
				default:
					t.Fatal("unexpected token fallback")
					return nil, nil
				}
			})
			token, err := a.LegacyToken(context.Background(), tokenURL+"/", "@alice:example.invalid", participation.RoomID, "DEVICE")
			if requests != 2 || (err == nil) != accepted {
				t.Fatalf("token acceptance=%v requests=%d error=%v", accepted, requests, err)
			}
			if accepted && (token.URL != sfuURL || token.JWT != jwt || strings.Contains(fmt.Sprintf("%v %#v", token, token), jwt)) {
				t.Fatal("unexpected or unredacted token")
			}
		})
	}
}

func TestMSC4195ChoosesMatchingVersionAndNeverChangesFlow(t *testing.T) {
	for _, stable := range []bool{false, true} {
		for _, status := range []int{200, 404, 403} {
			t.Run(fmt.Sprintf("stable=%v status=%d", stable, status), func(t *testing.T) {
				requests := 0
				a := authForTest(t, func(req *http.Request) (*http.Response, error) {
					requests++
					path := "/_matrix/client/unstable/io.element.msc4195/rtc/livekit/get_token"
					if stable {
						path = "/_matrix/client/v1/rtc/livekit/get_token"
					}
					body := requireRequest(t, req, "POST", hsHost, path, "Bearer "+clientBearer)
					if len(body) != 5 || string(body["server_name"]) != `"rtc.example.invalid"` || string(body["slot_id"]) != `"m.call#room"` || string(body["member_id"]) != `"fresh-join"` {
						t.Fatal("MSC4195 identity is not the current membership")
					}
					switch status {
					case 404:
						return mockReply(status, `{"errcode":"M_UNRECOGNIZED"}`), nil
					case 403:
						return mockReply(status, `{"errcode":"M_FORBIDDEN","error":"`+clientBearer+`"}`), nil
					default:
						return mockReply(status, `{"jwt":"`+jwt+`","url":"wss://other.example.invalid/livekit/sfu"}`), nil
					}
				})
				token, err := a.HomeserverToken(context.Background(), Features{StableMSC4195: stable}, focusHost, participation)
				if requests != 1 || (err == nil) != (status == 200) || errors.Is(err, ErrTokenEndpointUnavailable) != (status == 404) || err != nil && strings.Contains(err.Error(), clientBearer) {
					t.Fatalf("requests=%d err=%v", requests, err)
				}
				if status == 200 && (token.URL != sfuURL || token.JWT != jwt) {
					t.Fatal("response changed the SFU destination or did not carry the token")
				}
			})
		}
	}
}

func TestTokenRequestDoesNotContactUntrustedFocusOrFollowRedirect(t *testing.T) {
	hits := 0
	a := authForTest(t, func(req *http.Request) (*http.Response, error) {
		hits++
		switch hits {
		case 1:
			return mockReply(200, `{"access_token":"synthetic-openid","token_type":"Bearer","matrix_server_name":"example.invalid","expires_in":60}`), nil
		case 2:
			rep := mockReply(http.StatusTemporaryRedirect, `{"error":"synthetic-openid"}`)
			rep.Header = http.Header{"Location": {"https://other.example.invalid/token"}}
			return rep, nil
		default:
			t.Fatal("request followed external redirect")
			return nil, nil
		}
	})
	if _, err := a.LegacyToken(context.Background(), "https://other.example.invalid/livekit/jwt", "@a:b", participation.RoomID, "d"); err == nil || hits != 0 {
		t.Fatal("untrusted focus was used")
	}
	bad := participation
	bad.URL = "wss://other.example.invalid/livekit/sfu"
	if _, err := a.HomeserverToken(context.Background(), Features{}, focusHost, bad); err == nil || hits != 0 {
		t.Fatal("untrusted SFU was authorized")
	}
	if _, err := a.LegacyToken(context.Background(), tokenURL, "@a:b", participation.RoomID, "d"); err == nil || hits != 2 || strings.Contains(err.Error(), "synthetic-openid") {
		t.Fatalf("bad redirect outcome: %v", err)
	}
}

func TestLegacyStateLeaveAndDelegationUseExplicitOwnershipIdentifiers(t *testing.T) {
	var n int
	a := authForTest(t, func(req *http.Request) (*http.Response, error) {
		n++
		switch n {
		case 1:
			body := requireRequest(t, req, "PUT", hsHost, "/_matrix/client/v3/rooms/!room:example.invalid/state/org.matrix.msc3401.call.member/_@alice:example.invalid_DEVICE_m.call", "Bearer "+clientBearer)
			if len(body) != 0 || req.URL.Query().Get("org.matrix.msc4140.delay") != "30000" {
				t.Fatal("legacy leave is not a delayed state tombstone")
			}
			return mockReply(200, `{"delay_id":"delay-1"}`), nil
		case 2, 3:
			body := requireRequest(t, req, "POST", hsHost, "/_matrix/client/unstable/org.matrix.msc4140/delayed_events/delay-1", "Bearer "+clientBearer)
			if len(body) != 1 || n == 2 && string(body["action"]) != `"restart"` || n == 3 && string(body["action"]) != `"cancel"` {
				t.Fatal("wrong delay control")
			}
			return mockReply(200, "{}"), nil
		case 4:
			body := requireRequest(t, req, "POST", hsHost, "/_matrix/client/v1/rtc/livekit/delegate_delayed_leave", "Bearer "+clientBearer)
			if len(body) != 5 || string(body["delay_id"]) != `"delay-2"` || string(body["member_id"]) != `"fresh-join"` {
				t.Fatal("unbound delegation")
			}
			return mockReply(200, "{}"), nil
		default:
			t.Fatal("unexpected delay operation")
			return nil, nil
		}
	})
	ctx := context.Background()
	id, err := a.ArmLegacyLeave(ctx, participation.RoomID, "_@alice:example.invalid_DEVICE_m.call", 30*time.Second)
	if err != nil || id != "delay-1" {
		t.Fatalf("arm: %v", err)
	}
	if err = a.RestartLegacyLeave(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err = a.CancelLegacyLeave(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err = a.DelegateDelayedLeave(ctx, Features{StableMSC4195: true}, participation, "delay-2"); err != nil {
		t.Fatal(err)
	}
	if n != 4 {
		t.Fatalf("unexpected request count %d", n)
	}
}

func TestDelayErrorsDoNotBecomeASecondCreationOrAConfirmedLeave(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   error
	}{
		{404, `{"errcode":"M_NOT_FOUND"}`, ErrDelayMissing},
		{403, `{"errcode":"M_FORBIDDEN"}`, ErrDelayUnsupported},
		{400, `{"errcode":"M_UNRECOGNIZED"}`, ErrDelayUnsupported},
		{429, `{"errcode":"M_LIMIT_EXCEEDED"}`, nil},
		{200, `{}`, nil},
	} {
		n := 0
		a := authForTest(t, func(req *http.Request) (*http.Response, error) { n++; return mockReply(tc.status, tc.body), nil })
		id, err := a.ArmLegacyLeave(context.Background(), participation.RoomID, "owned-key", time.Second)
		if id != "" || err == nil || n != 1 || tc.want != nil && !errors.Is(err, tc.want) {
			t.Fatalf("%d: id=%q, n=%d, err=%v", tc.status, id, n, err)
		}
	}
	n := 0
	a := authForTest(t, func(req *http.Request) (*http.Response, error) {
		n++
		return nil, errors.New("synthetic timeout mentioning " + clientBearer)
	})
	if _, err := a.ArmLegacyLeave(context.Background(), participation.RoomID, "owned-key", time.Second); n != 1 || err == nil || strings.Contains(err.Error(), clientBearer) {
		t.Fatalf("unexpected ambiguous result: %v (%d requests)", err, n)
	}
}

func TestCredentialResponseIsBoundedEvenWithoutContentLength(t *testing.T) {
	a := authForTest(t, func(req *http.Request) (*http.Response, error) {
		return mockReply(200, strings.Repeat(" ", limitTokenBytes+1)), nil
	})
	if _, err := a.HomeserverToken(context.Background(), Features{}, focusHost, participation); err == nil {
		t.Fatal("unbounded token response accepted")
	}
}

func TestFreshDeviceQueryRequestsTheExactUserWithoutRetries(t *testing.T) {
	var attempts int
	a := authForTest(t, func(req *http.Request) (*http.Response, error) {
		attempts++
		body := requireRequest(t, req, "POST", hsHost, "/_matrix/client/v3/keys/query", "Bearer "+clientBearer)
		if len(body) != 2 || string(body["device_keys"]) != `{"@alice:example.invalid":[]}` || string(body["timeout"]) != "4000" {
			t.Fatal("not the exact fresh device bundle query")
		}
		return mockReply(503, `{"error":"unexpected credential echo"}`), nil
	})
	if _, err := a.QueryDeviceKeys(context.Background(), "@alice:example.invalid"); err == nil || attempts != 1 || strings.Contains(err.Error(), "echo") {
		t.Fatalf("fresh query failed open, leaked response or was retried: %v (%d)", err, attempts)
	}
}

func TestExistingComposePrivateSynapseHopDoesNotRelaxFocusPolicy(t *testing.T) {
	p, err := NewLocalPolicy("matrix.example.invalid")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAuthorization("http://synapse:8008", clientBearer, p, nil); err == nil {
		t.Fatal("generic caller accepted a non-TLS homeserver")
	}
	hits := 0
	a, err := NewComposeAuthorization(clientBearer, p, transportFunc(func(req *http.Request) (*http.Response, error) {
		hits++
		if req.URL.Scheme != "http" || req.URL.Host != "synapse:8008" || req.Header.Get("Authorization") != "Bearer "+clientBearer {
			t.Fatal("Compose request changed destination")
		}
		return mockReply(200, `{"jwt":"synthetic"}`), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	safe := participation
	safe.URL = "wss://matrix.example.invalid/livekit/sfu"
	if _, err := a.HomeserverToken(context.Background(), Features{StableMSC4195: true}, "matrix.example.invalid", safe); err != nil || hits != 1 {
		t.Fatalf("existing Compose host is not usable: %v", err)
	}
	safe.URL = "ws://matrix.example.invalid/livekit/sfu"
	if _, err := a.HomeserverToken(context.Background(), Features{}, "matrix.example.invalid", safe); err == nil || hits != 1 {
		t.Fatal("private Matrix client-server hop weakened SFU policy")
	}
}

func TestGroupDeviceQueryMakesOneExactPinnedRequestWithoutWildcards(t *testing.T) {
	ctx := context.Background()
	wanted := map[string]string{}
	for i := 0; i < 33; i++ {
		wanted[fmt.Sprintf("@member%d:example.invalid", i)] = fmt.Sprintf("DEVICE%d", i)
	}
	calls, live := 0, true
	a := authForTest(t, func(req *http.Request) (*http.Response, error) {
		calls++
		body := requireRequest(t, req, "POST", hsHost, "/_matrix/client/v3/keys/query", "Bearer "+clientBearer)
		var keys map[string][]string
		if json.Unmarshal(body["device_keys"], &keys) != nil || len(keys) != len(wanted) {
			t.Fatal("exact 33-device query was not batched")
		}
		for user, ids := range keys {
			if len(ids) != 1 || ids[0] != wanted[user] {
				t.Fatal("unapproved account, device or wildcard in group query")
			}
		}
		return mockReply(200, `{"device_keys":{}}`), nil
	})
	if _, e := a.QueryExactDeviceKeys(ctx, wanted, func() bool { return live }); e != nil || calls != 1 {
		t.Fatal("group requires one bounded exact request:", e, calls)
	}
	for _, w := range []map[string]string{{"@member0:example.invalid": "*"}, {"@member0:example.invalid": ""}} {
		if _, e := a.QueryExactDeviceKeys(ctx, w, func() bool { return live }); e == nil || calls != 1 {
			t.Fatal("invalid key query reached the network")
		}
	}
	live = false
	if _, e := a.QueryExactDeviceKeys(ctx, wanted, func() bool { return live }); e == nil || calls != 1 {
		t.Fatal("revoked group policy still queried keys")
	}
}
