//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInitialIssuancePreservesExistingNativeAndServerIdentities(t *testing.T) {
	for _, scenario := range []string{"fresh", "ambiguous", "remote-root", "forbidden-namespace", "native-pending", "second-device"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			goState := filepath.Join(dir, "go-state")
			native := filepath.Join(dir, "native-state")
			for _, p := range []string{goState, native, filepath.Join(native, "identities")} {
				if e := os.Mkdir(p, 0700); e != nil {
					t.Fatal(e)
				}
			}
			const user = "@ghost:example.org"
			if scenario == "native-pending" {
				h := sha256.Sum256([]byte(user))
				if e := os.Mkdir(filepath.Join(native, "identities", hex.EncodeToString(h[:])), 0700); e != nil {
					t.Fatal(e)
				}
			}
			reg := filepath.Join(dir, "registration.yaml")
			exclusive := "true"
			if scenario == "forbidden-namespace" {
				exclusive = "false"
			}
			if e := os.WriteFile(reg, []byte("as_token: test-as\nsender_localpart: bridge\nnamespaces:\n  users:\n    - exclusive: "+exclusive+"\n      regex: '@ghost:example[.]org'\n"), 0600); e != nil {
				t.Fatal(e)
			}
			p := initialProvisionPlan{GoState: goState, NativeState: native, Homeserver: "https://example.org", MatrixServer: "example.org", FocusServer: "example.org", Registration: reg, User: user, Login: "fixture"}
			lease, e := openStateLease(goState)
			if e != nil {
				t.Fatal(e)
			}
			defer lease.Close()
			logins, reads := 0, 0
			rt := issueHTTP(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host != "example.org" || r.URL.Scheme != "https" || r.URL.RawQuery != "" || r.GetBody != nil {
					t.Fatal("unscoped request")
				}
				reply := func(body string) (*http.Response, error) {
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
				}
				switch r.URL.Path {
				case "/_matrix/client/v3/keys/query":
					reads++
					if r.Header.Get("Authorization") != "Bearer test-as" {
						t.Fatal("wrong public-key policy")
					}
					if scenario == "remote-root" {
						return reply("{\"device_keys\":{},\"master_keys\":{\"@ghost:example.org\":{}}}")
					}
					return reply("{\"device_keys\":{}}")
				case "/_matrix/client/v3/login":
					logins++
					var raw map[string]json.RawMessage
					if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer test-as" || json.NewDecoder(r.Body).Decode(&raw) != nil || raw["device_id"] != nil {
						t.Fatal("would have reused a device or escaped token scope")
					}
					if scenario == "ambiguous" {
						return nil, errors.New("unknown POST result")
					}
					return reply("{\"user_id\":\"@ghost:example.org\",\"device_id\":\"GO1\",\"access_token\":\"test-new-device\"}")
				case "/_matrix/client/v3/account/whoami":
					if r.Header.Get("Authorization") != "Bearer test-new-device" {
						t.Fatal("used appservice token as device")
					}
					return reply("{\"user_id\":\"@ghost:example.org\",\"device_id\":\"GO1\"}")
				case "/_matrix/client/v3/devices":
					if scenario == "second-device" {
						return reply("{\"devices\":[{\"device_id\":\"GO1\"},{\"device_id\":\"existing\"}]}")
					}
					return reply("{\"devices\":[{\"device_id\":\"GO1\"}]}")
				}
				t.Fatalf("unplanned request %s", r.URL.Path)
				return nil, nil
			})
			a, e := issueInitialGoLogin(ctx, p, lease, rt)
			ok := scenario == "fresh"
			if (e == nil) != ok {
				t.Fatalf("outcome for %s: %v", scenario, e)
			}
			b, e := issueInitialGoLogin(ctx, p, lease, rt)
			if (e == nil) != ok || a != b {
				t.Fatalf("restart changed issuance: %v", e)
			}
			expect := 0
			if ok || scenario == "ambiguous" || scenario == "second-device" {
				expect = 1
			}
			if logins != expect {
				t.Fatalf("login count %d; expected %d", logins, expect)
			}
			if (scenario == "forbidden-namespace" || scenario == "native-pending") && reads != 0 {
				t.Fatal("checked forbidden or native ghost remotely")
			}
		})
	}
}

func TestPortalBoundInitialIssuanceRechecksOwnerAndPeerBeforeLogin(t *testing.T) {
	for _, scenario := range []string{"dm", "wrong-peer", "owner-left", "owner-left-during-issuance", "aggregate-group", "independent-group", "wrong-group-identity"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := discoveryPlanFixture(t)
			p := initialProvisionPlan{GoState: filepath.Dir(fixture.Registration), Homeserver: fixture.Homeserver, MatrixServer: fixture.MatrixServer,
				FocusServer: fixture.FocusServer, Registration: fixture.Registration, User: inventoryGhost, Login: "test-login",
				PortalRoom: "!portal:example.invalid", PortalRole: "dm", PortalOwner: inventoryHuman, PortalPeer: "123@s.whatsapp.net"}
			group := strings.Contains(scenario, "group")
			if group {
				p.PortalPeer = "456@g.us"
				p.PortalRole = "independent_group"
			}
			if scenario == "aggregate-group" || scenario == "wrong-group-identity" {
				p.PortalRole = "aggregate_group"
				if scenario == "aggregate-group" {
					p.User = inventoryBot
				}
			}
			if scenario == "wrong-peer" {
				p.PortalPeer = "999@s.whatsapp.net"
			}
			lease, err := openStateLease(p.GoState)
			if err != nil {
				t.Fatal(err)
			}
			defer lease.Close()
			scans, loginPosts := 0, 0
			calls := issueHTTP(func(r *http.Request) (*http.Response, error) {
				respond := func(body string) (*http.Response, error) {
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
				}
				if r.URL.Host != "example.invalid" || r.URL.Scheme != "https" {
					t.Fatal("request escaped the configured homeserver")
				}
				impersonation := r.URL.Query().Get("user_id")
				switch r.URL.Path {
				case "/_matrix/client/v3/rooms/!portal:example.invalid/state":
					if r.Method != "GET" || impersonation != inventoryBot || r.Header.Get("Authorization") != "Bearer fixture-as-token" {
						t.Fatal("portal check did not use the read-only registered bot")
					}
					scans++
					return respond(portalStateFixture(t, group, func(state []map[string]any) []map[string]any {
						if scenario == "owner-left" || (scenario == "owner-left-during-issuance" && scans == 2) {
							for _, event := range state {
								if event["state_key"] == inventoryHuman {
									event["content"] = map[string]string{"membership": "leave"}
								}
							}
						}
						return state
					}))
				case "/_matrix/client/v3/account/whoami":
					if impersonation == inventoryBot && r.Header.Get("Authorization") == "Bearer fixture-as-token" {
						return respond(`{"user_id":"` + inventoryBot + `"}`)
					}
					if impersonation == "" && r.Header.Get("Authorization") == "Bearer test-new-device" {
						return respond(`{"user_id":"` + p.User + `","device_id":"PORTALDEV"}`)
					}
				case "/_matrix/client/v3/keys/query":
					return respond(`{"device_keys":{}}`)
				case "/_matrix/client/v3/login":
					if r.Method != "POST" || impersonation != "" || scans != 2 {
						t.Fatal("unguarded login")
					}
					loginPosts++
					return respond(`{"user_id":"` + p.User + `","device_id":"PORTALDEV","access_token":"test-new-device"}`)
				case "/_matrix/client/v3/devices":
					return respond(`{"devices":[{"device_id":"PORTALDEV"}]}`)
				}
				t.Fatalf("unexpected request: %s", r.URL.Path)
				return nil, nil
			})
			got, err := issueInitialGoLogin(context.Background(), p, lease, calls)
			want := scenario == "dm" || scenario == "aggregate-group" || scenario == "independent-group"
			if want && (err != nil || got.Device != "PORTALDEV" || loginPosts != 1) {
				t.Fatalf("matching portal did not issue exactly once: err=%v scans=%d logins=%d", err, scans, loginPosts)
			}
			if !want && (err == nil || loginPosts != 0) {
				t.Fatalf("mismatched portal was not stopped: err=%v scans=%d logins=%d", err, scans, loginPosts)
			}
			if scenario == "owner-left-during-issuance" && scans != 2 {
				t.Fatalf("expected recheck before POST, got %d", scans)
			}
		})
	}
}

func TestPortalBoundInitialProfileNeedsIndependentlyApprovedRoute(t *testing.T) {
	p := initialProvisionPlan{Login: "local-login", User: inventoryGhost, PortalRoom: "!portal:example.invalid",
		PortalRole: "dm", PortalOwner: inventoryHuman, PortalPeer: "123@s.whatsapp.net"}
	route := allowedRoute{Login: p.Login, Ghost: p.User, Room: p.PortalRoom, User: p.PortalOwner, Provider: p.PortalPeer, Slot: "m.call#room"}
	approve := approvalPlan{Routes: []allowedRoute{route}}
	if !initialPortalApproved(p, approve) || initialPortalApproved(p, approvalPlan{}) {
		t.Fatal("direct profile must match the approved route")
	}
	approve.Routes[0].Login = "wrong"
	if initialPortalApproved(p, approve) {
		t.Fatal("portal proof was allowed to replace the approved login")
	}
	p.PortalRole, p.PortalPeer = "independent_group", "456@g.us"
	route.Group, route.Provider, route.Ghost = true, p.PortalPeer, inventoryBot
	approve.Routes[0] = route
	approve.GroupPublishers = []allowedGroupPublisher{{Login: p.Login, Room: p.PortalRoom, Slot: route.Slot, GroupJID: p.PortalPeer, Ghost: p.User}}
	if !initialPortalApproved(p, approve) {
		t.Fatal("matching independent publisher rejected")
	}
	approve.GroupPublishers[0].Slot = "different"
	if initialPortalApproved(p, approve) {
		t.Fatal("accepted publisher under another slot")
	}
}
