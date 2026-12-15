//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
	"golang.org/x/sys/unix"
)

func TestMigrationWorkflowOnlyPublishesEnabledConfigAfterValidatedNativeFallback(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "config")
	if e := os.Mkdir(root, 0700); e != nil {
		t.Fatal(e)
	}
	w := migrationWorkflow{plan: migrationWorkflowPlan{Directory: root, QueryGhost: "@ghost:example.org", QueryLogin: "login", Keys: 5},
		shadow: filepath.Join(root, "shadow-worker.json"), ready: filepath.Join(root, "worker.json")}
	v := migrationFixture(t)
	w.profiles.NativeState = v.fallback
	w.profiles.Profiles = []issueTarget{{User: "@ghost:example.org", Login: "login"}}
	d := deviceConfig{User: "@ghost:example.org", Login: "login", Device: "GO"}
	c := config{StateDir: v.config.StateDir, SocketPolicy: &workeripc.LocalWorkerSocketPolicy{GroupID: 2000, BridgeUID: 2001},
		ApprovalFile: filepath.Join(root, "approvals.json"), ReplayRetentionDays: 90, Profiles: []deviceConfig{d}}
	trusted, signed := exactOldSignedKeys(t, "@caller:example.org", "PEER")
	w.approvals = approvalPlan{Revision: 2, Devices: []approvalSeed{{User: "@caller:example.org", Device: "PEER", Master: trusted}},
		Routes: []allowedRoute{{Login: d.Login, Ghost: d.User, User: "@caller:example.org", Device: "PEER", Direction: "incoming",
			Provider: "123@s.whatsapp.net", Room: "!room:example.org", Slot: "m.call#room"}}}
	var migrated, validated int
	allow := false
	ops := migrationWorkflowOps{
		migrate: func(_ context.Context, p issuePlan, tgt issueTarget, keys int) error {
			migrated++
			if p.NativeState != w.profiles.NativeState || tgt.User != d.User || keys != 5 {
				t.Fatal("migrated wrong profile")
			}
			return nil
		},
		initial: func(context.Context, initialProvisionPlan, int) error { t.Fatal("unplanned new identity"); return nil },
		shadow: func(p issuePlan, out string) (config, error) {
			if out != w.shadow || migrated == 0 || len(p.Profiles) != 1 {
				t.Fatal("shadow generated before profile")
			}
			return c, nil
		},
		approval: func(task context.Context, cfg config, issued deviceConfig, plan approvalPlan) ([]byte, error) {
			if cfg.EnableCalls || issued != d || plan.Revision != 2 {
				t.Fatal("prepared or widened policy unexpectedly")
			}
			return compileApprovalPlan(task, cfg, plan, func(_ context.Context, scope map[string]string) ([]byte, error) {
				if len(scope) != 1 || scope["@caller:example.org"] != "PEER" {
					t.Fatal("approval query widened")
				}
				return []byte(signed), nil
			})
		},
		verify: func(_ context.Context, on config, native string, retention uint16) error {
			validated++
			if !on.EnableCalls || on.EnableGroups || native != w.profiles.NativeState || retention != 90 {
				t.Fatal("activation changed a route or fallback")
			}
			if !allow {
				return errors.New("synthetic missing native readiness")
			}
			return nil
		},
	}
	if e := prepareMigrationWorkflow(ctx, w, ops); e == nil || !absentFile(w.ready) {
		t.Fatal("failed verification produced activated config")
	}
	disabled, e := os.ReadFile(w.shadow)
	if e != nil {
		t.Fatal(e)
	}
	var state config
	if json.Unmarshal(disabled, &state) != nil || state.EnableCalls {
		t.Fatal("shadow begins enabled")
	}
	allow = true
	if e := prepareMigrationWorkflow(ctx, w, ops); e != nil {
		t.Fatal(e)
	}
	enabled, e := os.ReadFile(w.ready)
	if e != nil || json.Unmarshal(enabled, &state) != nil || !state.EnableCalls || validated != 2 {
		t.Fatal("prepared configuration did not enable exactly the approved paths")
	}
	if e := prepareMigrationWorkflow(ctx, w, ops); e != nil {
		t.Fatal("could not resume exact completed configuration", e)
	}
	if current, e := os.ReadFile(w.ready); e != nil || !bytes.Equal(enabled, current) {
		t.Fatal("resuming overwrote the enabled configuration")
	}
	if e := os.WriteFile(c.ApprovalFile, []byte("{}"), 0600); e != nil {
		t.Fatal(e)
	}
	before := validated
	if e := prepareMigrationWorkflow(ctx, w, ops); e == nil || validated != before {
		t.Fatal("a conflicting policy was replaced")
	}
}

func TestWorkflowResolvesOnlyTheExactLocallyIssuedGroupDevice(t *testing.T) {
	c := config{Profiles: []deviceConfig{{Login: "L", User: "@child:example.org", Device: "verified-local-device"}}}
	p := approvalPlan{GroupPublishers: []allowedGroupPublisher{{Login: "L", Ghost: "@child:example.org"}}}
	out, e := resolveWorkflowPublishers(c, p, false)
	if e != nil || out.GroupPublishers[0].MatrixDevice != "verified-local-device" || p.GroupPublishers[0].MatrixDevice != "" {
		t.Fatal("publisher did not bind the exact issued identity")
	}
	p.GroupPublishers[0].MatrixDevice = "bad-override"
	if _, e := resolveWorkflowPublishers(c, p, false); e == nil {
		t.Fatal("explicit different device was silently replaced")
	}
	p.GroupPublishers[0].Ghost = "@foreign:example.org"
	if _, e := resolveWorkflowPublishers(c, p, true); e == nil {
		t.Fatal("unissued group identity accepted")
	}
}

func TestFreshGoPreparationRejectsFallbackAndForeignReplayBeforeAnyIssuance(t *testing.T) {
	root := t.TempDir()
	state, cfgDir, run := filepath.Join(root, "state"), filepath.Join(root, "config"), filepath.Join(root, "runtime")
	replay := filepath.Join(state, "seen-calls")
	for _, path := range []string{state, replay, cfgDir, run} {
		if e := os.Mkdir(path, 0700); e != nil {
			t.Fatal(e)
		}
	}
	if e := os.Chmod(run, 0710); e != nil {
		t.Fatal(e)
	}
	var st unix.Stat_t
	if e := unix.Lstat(run, &st); e != nil {
		t.Fatal(e)
	}
	if st.Gid == 0 {
		if e := os.Chown(run, -1, 2001); e != nil {
			t.Fatal(e)
		}
		st.Gid = 2001
	}
	q, a, w, i := filepath.Join(cfgDir, "profiles.json"), filepath.Join(cfgDir, "approval-plan.json"), filepath.Join(cfgDir, "migration-plan.json"), filepath.Join(cfgDir, "initial.json")
	write := func(path string, v any) {
		t.Helper()
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, b, 0600); e != nil {
			t.Fatal(e)
		}
	}
	ghost := "@ghost:example.org"
	trusted, _ := exactOldSignedKeys(t, "@caller:example.org", "PEER")
	initial := initialProvisionPlan{GoState: state, Homeserver: "http://synapse:8008", MatrixServer: "example.org",
		FocusServer: "rtc.example.org", Registration: filepath.Join(root, "register.yaml"),
		User: ghost, Login: "login"}
	write(i, initial)
	write(a, approvalPlan{Revision: 1, Devices: []approvalSeed{{User: "@caller:example.org", Device: "PEER", Master: trusted}},
		Routes: []allowedRoute{{Login: "login", Ghost: ghost, User: "@caller:example.org", Device: "PEER", Direction: "incoming",
			Provider: "123@s.whatsapp.net", Room: "!room:example.org", Slot: "m.call#room"}}})
	workflow := migrationWorkflowPlan{ProfilesFile: q, ApprovalsFile: a, Directory: cfgDir, QueryLogin: "login", QueryGhost: ghost, Keys: 5}
	write(w, workflow)
	profiles := issuePlan{GoState: state, Homeserver: initial.Homeserver, MatrixServer: initial.MatrixServer, FocusServer: initial.FocusServer, Registration: initial.Registration,
		InitialProfiles: []string{i}, Shadow: &shadowSettings{Socket: filepath.Join(run, "worker.sock"), ReplayDir: replay, ReplayRetentionDays: 90,
			ApprovalFile: filepath.Join(cfgDir, "approvals.json"), SocketPolicy: &workeripc.LocalWorkerSocketPolicy{GroupID: st.Gid, BridgeUID: 2002}}}
	write(q, profiles)
	got, e := readGoPreparation(w, true)
	if e != nil || len(got.initial) != 1 || got.initial[0] != initial || !absentFile(got.ready) {
		t.Fatal("could not preflight a fresh install, or preflight wrote a ready file", e)
	}
	// The old installer aliased its input to the policy output.
	aliased := workflow
	aliased.ApprovalsFile = profiles.Shadow.ApprovalFile
	body, e := os.ReadFile(a)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(aliased.ApprovalsFile, body, 0600); e != nil {
		t.Fatal(e)
	}
	write(w, aliased)
	if _, e = readGoPreparation(w, true); e == nil {
		t.Fatal("accepted an approval input at the installed policy path")
	}
	if e = os.Remove(aliased.ApprovalsFile); e != nil {
		t.Fatal(e)
	}
	write(w, workflow)
	if _, e = readMigrationWorkflow(w); e == nil {
		t.Fatal("migration tried to treat the fresh Go ledger as an existing fallback")
	}
	profiles.NativeState = filepath.Join(root, "native")
	write(q, profiles)
	if _, e = readGoPreparation(w, true); e == nil {
		t.Fatal("clean path accepted a native fallback")
	}
	profiles.NativeState = ""
	profiles.Shadow.ReplayDir = filepath.Join(root, "seen-calls")
	if e = os.Mkdir(profiles.Shadow.ReplayDir, 0700); e != nil {
		t.Fatal(e)
	}
	write(q, profiles)
	if _, e = readGoPreparation(w, true); e == nil {
		t.Fatal("clean path accepted a foreign anti-replay ledger")
	}
}
