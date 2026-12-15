//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
)

func TestBootstrapNewGoDeviceCommitsProfileWithoutFallback(t *testing.T) {
	for _, denied := range []bool{false, true} {
		t.Run(map[bool]string{true: "UIA requirement stops without escalation", false: "fresh profile reopens without rewriting keys"}[denied], func(t *testing.T) {
			ctx := context.Background()
			const user = "@newghost:example.org"
			const device = "NEW_GO"
			const prefix = "/_matrix/client/v3/user/" + user + "/account_data/"
			const sel = "m.secret_storage.default_key"
			state := filepath.Join(t.TempDir(), "go-state")
			if e := os.Mkdir(state, 0700); e != nil {
				t.Fatal(e)
			}
			reg := filepath.Join(filepath.Dir(state), "registration.yaml")
			if e := os.WriteFile(reg, []byte("as_token: mock-exclusive-appservice\nsender_localpart: bot\nnamespaces:\n  users:\n    - exclusive: true\n      regex: '@newghost:example[.]org'\n"), 0600); e != nil {
				t.Fatal(e)
			}
			native := filepath.Join(filepath.Dir(state), "old-native")
			for _, folder := range []string{native, filepath.Join(native, "seen-calls")} {
				if e := os.Mkdir(folder, 0700); e != nil {
					t.Fatal(e)
				}
			}
			plan := initialProvisionPlan{GoState: state, NativeState: native, Homeserver: "https://example.org", FocusServer: "example.org", MatrixServer: "example.org", Registration: reg, User: user, Login: "fixture-go"}
			logins := 0

			credentials := map[string]json.RawMessage{}
			var imported map[string]any
			pub := map[string]json.RawMessage{}
			var writes []string
			otks := 0
			var backed map[string]json.RawMessage
			reply := func(status int, body any) (*http.Response, error) {
				b, e := json.Marshal(body)
				if e != nil {
					t.Fatal(e)
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(b))}, nil
			}
			missing := map[string]string{"errcode": "M_NOT_FOUND"}
			transport := issueHTTP(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host != "example.org" || r.URL.Scheme != "https" || r.GetBody != nil ||
					r.URL.RawQuery != "" {
					t.Fatal("request escaped exact authenticated scope")
				}
				parse := func() map[string]json.RawMessage {
					var b map[string]json.RawMessage
					if r.Body == nil || json.NewDecoder(r.Body).Decode(&b) != nil {
						t.Fatal("expected JSON body")
					}
					return b
				}
				if r.Header.Get("Authorization") == "Bearer mock-exclusive-appservice" {
					switch r.URL.Path {
					case "/_matrix/client/v3/login":
						params := parse()
						var target map[string]string
						if r.Method != "POST" || len(params) != 3 || json.Unmarshal(params["identifier"], &target) != nil ||
							target["user"] != user || target["type"] != "m.id.user" || string(params["type"]) != "\"m.login.application_service\"" || params["device_id"] != nil {
							t.Fatal("initial login escaped exact exclusive registration")
						}
						logins++
						return reply(200, map[string]string{"user_id": user, "device_id": device, "access_token": "mock-device-access"})
					case "/_matrix/client/v3/keys/query":
						var requested map[string][]string
						params := parse()
						if r.Method != "POST" || json.Unmarshal(params["device_keys"], &requested) != nil || len(requested) != 1 ||
							requested[user] == nil || len(requested[user]) != 0 {
							t.Fatal("initial key check was not scoped to the exact ghost")
						}
						return reply(200, map[string]any{"device_keys": map[string]any{}})
					default:
						t.Fatalf("appservice token was used for a device operation: %s", r.URL.Path)
					}
				}
				if r.Header.Get("Authorization") != "Bearer mock-device-access" {
					t.Fatal("unexpected token")
				}
				switch r.URL.Path {
				case "/_matrix/client/v3/account/whoami":
					return reply(200, map[string]string{"user_id": user, "device_id": device})
				case "/_matrix/client/v3/devices":
					return reply(200, map[string]any{"devices": []map[string]string{{"device_id": device}}})
				case "/_matrix/client/v3/room_keys/version":
					switch r.Method {
					case "GET":
						if backed == nil {
							return reply(404, missing)
						}
						return reply(200, backed)
					case "POST":
						if backed != nil || credentials[sel] == nil || len(pub) != 3 {
							t.Fatal("created or replaced backup out of order")
						}
						backed = parse()
						if len(backed) != 2 || backed["auth_data"] == nil {
							t.Fatal("malformed synthetic backup")
						}
						backed["version"] = json.RawMessage("\"1\"")
						backed["count"] = json.RawMessage("0")
						backed["etag"] = json.RawMessage("\"synthetic\"")
						writes = append(writes, "backup-version")
						return nil, errors.New("synthetic lost response after backup creation")
					default:
						t.Fatal("backup was modified instead of created")
					}
				case "/_matrix/client/v3/keys/query":
					req := parse()
					var wanted map[string][]string
					if json.Unmarshal(req["device_keys"], &wanted) != nil || len(wanted) != 1 || wanted[user] == nil ||
						len(wanted[user]) > 1 || len(wanted[user]) == 1 && wanted[user][0] != device {
						t.Fatal("key lookup widened scope")
					}
					query := map[string]any{"device_keys": map[string]any{}, "failures": map[string]any{}}
					if imported != nil {
						query["device_keys"] = map[string]any{user: map[string]any{device: imported}}
					}
					for input, output := range map[string]string{"master_key": "master_keys", "self_signing_key": "self_signing_keys", "user_signing_key": "user_signing_keys"} {
						if pub[input] != nil {
							query[output] = map[string]json.RawMessage{user: pub[input]}
						}
					}
					return reply(200, query)
				case "/_matrix/client/v3/keys/upload":
					b := parse()
					if raw := b["device_keys"]; raw != nil {
						writes = append(writes, "device")
						if imported != nil || json.Unmarshal(raw, &imported) != nil {
							t.Fatal("replaced device")
						}
					}
					if raw := b["one_time_keys"]; raw != nil {
						writes = append(writes, "OTK")
						var batch map[string]json.RawMessage
						if otks != 0 || credentials[sel] == nil || backed == nil || credentials["m.megolm_backup.v1"] == nil || json.Unmarshal(raw, &batch) != nil {
							t.Fatal("wrong OTK order or retry")
						}
						otks = len(batch)
					}
					return reply(200, map[string]any{"one_time_key_counts": map[string]int{"signed_curve25519": otks}})
				case "/_matrix/client/v3/keys/device_signing/upload":
					b := parse()
					writes = append(writes, "roots")
					if len(pub) != 0 || b["auth"] != nil || len(b) != 3 || imported == nil || len(credentials) != 4 {
						t.Fatal("invalid key publication order or retry")
					}
					if denied {
						return reply(401, map[string]any{"session": "synthetic", "flows": []any{}})
					}
					pub = b
					return nil, errors.New("synthetic lost cross-signing response after commitment")
				case "/_matrix/client/v3/keys/signatures/upload":
					writes = append(writes, "signature")
					if credentials[sel] == nil || len(pub) != 3 {
						t.Fatal("signed before confirming recovery")
					}
					raw := parse()
					var docs map[string]json.RawMessage
					var signed map[string]any
					if json.Unmarshal(raw[user], &docs) != nil || json.Unmarshal(docs[device], &signed) != nil {
						t.Fatal("signature target changed")
					}
					cur := imported["signatures"].(map[string]any)[user].(map[string]any)
					for k, v := range signed["signatures"].(map[string]any)[user].(map[string]any) {
						cur[k] = v
					}
					return reply(200, map[string]any{"failures": map[string]any{}})
				}
				event, ok := strings.CutPrefix(r.URL.Path, prefix)
				if !ok {
					t.Fatalf("unexpected API: %s", r.URL.Path)
				}
				if r.Method == "GET" {
					if old := credentials[event]; old != nil {
						return reply(200, old)
					}
					return reply(404, missing)
				}
				if r.Method != "PUT" || credentials[event] != nil {
					t.Fatal("replaced existing recovery data")
				}
				if event == sel && len(pub) != 3 {
					t.Fatal("selector before public roots")
				}
				received, e := io.ReadAll(r.Body)
				if e != nil {
					t.Fatal(e)
				}
				credentials[event] = received
				writes = append(writes, event)
				return reply(200, map[string]any{})
			})
			first, e := provisionInitialProfile(ctx, plan, 3, transport)
			before := len(writes)
			if logins != 1 {
				t.Fatalf("initial issuance count: %d", logins)
			}
			if denied {
				if e == nil || first != "" || before != 6 || credentials[sel] != nil {
					t.Fatalf("UIA must fail closed: %v, writes: %v", e, writes)
				}
			} else {
				if e != nil || first == "" || otks != 3 || before != 13 {
					t.Fatalf("new profile: %v, writes: %v", e, writes)
				}
				raw, e := readPrivateFile(first, 16<<10)
				if e != nil {
					t.Fatal(e)
				}
				var profile deviceConfig
				if json.Unmarshal(raw, &profile) != nil || !profile.InitialOnly || profile.FallbackDevice != "" ||
					profile.Device != device || profile.ApprovedMaster == "" || strings.Contains(string(raw), "mock-device-access") {
					t.Fatal("wrong readiness descriptor")
				}
			}
			if !denied {
				base := filepath.Join(filepath.Dir(state), "go-config")
				if e := os.Mkdir(base, 0700); e != nil {
					t.Fatal(e)
				}
				one := filepath.Join(base, "initial-plan.json")
				b, e := json.Marshal(plan)
				if e != nil || os.WriteFile(one, b, 0600) != nil {
					t.Fatal("could not write fixture plan")
				}
				candidate := issuePlan{GoState: plan.GoState, NativeState: plan.NativeState, Homeserver: plan.Homeserver,
					MatrixServer: plan.MatrixServer, FocusServer: plan.FocusServer, Registration: plan.Registration, InitialProfiles: []string{one},
					Shadow: &shadowSettings{Socket: "/run/mautrix-whatsapp-call-go/worker.sock",
						SocketPolicy: &workeripc.LocalWorkerSocketPolicy{BridgeUID: 1001, GroupID: 29319},
						ReplayDir:    filepath.Join(native, "seen-calls"), ReplayRetentionDays: 90, ApprovalFile: filepath.Join(base, "approvals.json")}}
				output := filepath.Join(base, "shadow-worker.json")
				if e := prepareShadowConfig(candidate, output); e != nil {
					t.Fatal(e)
				}
				cfg, e := loadConfig(output)
				if e != nil || cfg.EnableCalls || len(cfg.Profiles) != 1 || !cfg.Profiles[0].InitialOnly {
					t.Fatalf("initial profile did not enter disabled configuration: %v", e)
				}
				candidate.InitialProfiles = append(candidate.InitialProfiles, one)
				if prepareShadowConfig(candidate, filepath.Join(base, "duplicate.json")) == nil {
					t.Fatal("duplicate initial identity accepted")
				}
			}

			next, e := provisionInitialProfile(ctx, plan, 3, transport)
			if logins != 1 || len(writes) != before || (e != nil) != denied || next != first {
				t.Fatalf("restart mutated bootstrap: %v, logins: %d, writes: %v", e, logins, writes)
			}
			if !denied {
				previous := backed["auth_data"]
				backed["auth_data"] = json.RawMessage("{}")
				if path, e := provisionInitialProfile(ctx, plan, 3, transport); e == nil || path != "" || len(writes) != before {
					t.Fatal("a foreign backup activated or rewrote the existing profile")
				}
				backed["auth_data"] = previous
				ver := backed["version"]
				backed["version"] = json.RawMessage("\"different-version\"")
				if path, e := provisionInitialProfile(ctx, plan, 3, transport); e == nil || path != "" || len(writes) != before {
					t.Fatal("identical public key under a new version was accepted")
				}
				backed["version"] = ver
			}
		})
	}
}
