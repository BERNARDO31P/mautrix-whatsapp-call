//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
)

type migrationWorkflowPlan struct {
	ProfilesFile                string `json:"profiles_plan_file"`
	ApprovalsFile               string `json:"approvals_plan_file"`
	Directory                   string `json:"go_config_directory"`
	QueryLogin                  string `json:"query_login_id"`
	QueryGhost                  string `json:"query_ghost_user_id"`
	Keys                        int    `json:"one_time_key_target"`
	LegacyTrust                 bool   `json:"import_legacy_trust,omitempty"`
	Discover                    bool   `json:"discover_legacy_routes,omitempty"`
	PreserveCurrentRestrictions bool   `json:"preserve_current_restrictions,omitempty"`
}

type migrationWorkflow struct {
	plan      migrationWorkflowPlan
	profiles  issuePlan
	approvals approvalPlan
	initial   []initialProvisionPlan
	shadow    string
	ready     string
}

func readMigrationWorkflow(path string) (migrationWorkflow, error) {
	return readGoPreparation(path, false)
}

func readGoPreparation(path string, clean bool) (migrationWorkflow, error) {
	var work migrationWorkflow
	raw, e := readPrivateFile(path, 32<<10)
	if e != nil {
		return work, e
	}
	defer clear(raw)
	if strictjson.Decode(raw, &work.plan, true) != nil {
		return work, errConfig
	}
	m := work.plan
	if privateDir(m.Directory, false) != nil ||
		((m.QueryLogin == "" || m.QueryGhost == "") && !(m.LegacyTrust && m.Discover && m.QueryLogin == "" && m.QueryGhost == "")) ||
		m.Keys < 1 || m.Keys > 50 || m.ProfilesFile == m.ApprovalsFile {
		return work, errConfig
	}
	work.shadow = filepath.Join(m.Directory, "shadow-worker.json")
	work.ready = filepath.Join(m.Directory, "worker.json")
	p, e := readIssuePlanMode(m.ProfilesFile, clean)
	if e != nil {
		return work, e
	}
	if p.Shadow == nil || p.Shadow.ApprovalFile != filepath.Join(m.Directory, "approvals.json") ||
		within(p.NativeState, m.Directory) || within(m.Directory, p.NativeState) ||
		m.Directory == p.GoState || within(m.Directory, p.GoState) || within(p.GoState, m.Directory) {
		return work, errConfig
	}
	for _, file := range []string{path, m.ProfilesFile, m.ApprovalsFile} {
		if file == work.shadow || file == work.ready || file == p.Shadow.ApprovalFile {
			return work, errConfig
		}
	}
	approved, e := readApprovalPlan(m.ApprovalsFile)
	if e != nil {
		return work, e
	}
	if m.PreserveCurrentRestrictions && (clean || !m.LegacyTrust || !m.Discover || len(p.InitialProfiles) != 0) {
		return work, errConfig
	}
	if !m.PreserveCurrentRestrictions && (len(p.PreservedNative) != 0 || len(approved.OwnerCandidates) != 0) {
		return work, errConfig
	}
	cfg := config{StateDir: p.GoState, Socket: p.Shadow.Socket, SocketPolicy: p.Shadow.SocketPolicy, ServerName: p.FocusServer,
		Homeserver: p.Homeserver, ReplayDir: p.Shadow.ReplayDir, ReplayRetentionDays: p.Shadow.ReplayRetentionDays}
	if cfg.SocketPolicy == nil || !cfg.socketContract() || (!clean && verifySharedNativeReplay(cfg, p.NativeState) != nil) ||
		(clean && verifyFreshGoReplay(cfg) != nil) || workeripc.CheckWorkerSocketDirectory(cfg.Socket, cfg.SocketPolicy) != nil {
		return work, errConfig
	}
	used := map[string]bool{}
	appendProfile := func(login, user string) bool {
		if used[user] {
			return false
		}
		used[user] = true
		hash := sha256.Sum256([]byte(login + "\x00" + user))
		cfg.Profiles = append(cfg.Profiles, deviceConfig{Login: login, User: user, Device: "local-" + hex.EncodeToString(hash[:8])})
		return true
	}
	for _, target := range p.Profiles {
		if !appendProfile(target.Login, target.User) {
			return work, errConfig
		}
		if _, e = observeNativeRecovery(p.GoState, target.User, target.FallbackDevice, p.NativeState); e != nil {
			return work, e
		}
	}
	for _, file := range p.InitialProfiles {
		if file == work.shadow || file == work.ready || file == p.Shadow.ApprovalFile {
			return work, errConfig
		}
		plan, e := readInitialProvisionPlan(file)
		if e != nil || plan.GoState != p.GoState || plan.NativeState != p.NativeState || plan.Homeserver != p.Homeserver ||
			plan.MatrixServer != p.MatrixServer || plan.FocusServer != p.FocusServer || plan.Registration != p.Registration ||
			!initialPortalApproved(plan, approved) || !appendProfile(plan.Login, plan.User) || verifyNoNativeProfileForInitial(plan) != nil {
			return work, errConfig
		}
		work.initial = append(work.initial, plan)
	}
	if os.Getenv("RTC_GO_PREPARATION_CONTAINER") == "1" {
		gid, gok := canonicalNumber(os.Getenv("RTC_EXPECTED_SOCKET_GID"))
		uid, uok := canonicalNumber(os.Getenv("RTC_EXPECTED_CONNECTOR_UID"))
		days, dok := canonicalNumber(os.Getenv("RTC_EXPECTED_REPLAY_RETENTION"))
		if clean || !gok || !uok || !dok || cfg.SocketPolicy.GroupID != gid || cfg.SocketPolicy.BridgeUID != uid ||
			uint32(cfg.ReplayRetentionDays) != days || p.GoState != goStateMount || p.NativeState != nativeReadOnlyMount ||
			m.Directory != goConfigMount || p.Registration != prepRegistrationMount || cfg.Socket != goSocketMount+"/worker.sock" ||
			cfg.ReplayDir != replayMount {
			return work, errConfig
		}
	}
	if os.Getenv("RTC_GO_FRESH_PREPARATION_CONTAINER") == "1" {
		gid, gok := canonicalNumber(os.Getenv("RTC_EXPECTED_SOCKET_GID"))
		uid, uok := canonicalNumber(os.Getenv("RTC_EXPECTED_CONNECTOR_UID"))
		if !clean || !gok || !uok || uid == 0 || cfg.SocketPolicy.GroupID != gid ||
			cfg.SocketPolicy.BridgeUID != uid || uint32(os.Getegid()) != gid || p.GoState != goStateMount ||
			m.Directory != goConfigMount || p.Registration != prepRegistrationMount ||
			cfg.Socket != goSocketMount+"/worker.sock" || cfg.ReplayDir != filepath.Join(goStateMount, "seen-calls") {
			return work, errConfig
		}
	}
	if m.LegacyTrust && m.Discover && m.QueryLogin == "" && len(p.Profiles) > 0 {
		work.plan.QueryLogin, m.QueryLogin = p.Profiles[0].Login, p.Profiles[0].Login
		work.plan.QueryGhost, m.QueryGhost = p.Profiles[0].User, p.Profiles[0].User
	}
	if _, ok := migrationProfile(cfg, m.QueryLogin, m.QueryGhost); !ok {
		return work, errConfig
	}
	placeholder, e := resolveWorkflowPublishers(cfg, approved, true)
	if e != nil {
		return work, e
	}
	if m.LegacyTrust {
		if clean || os.Getenv("RTC_GO_PREPARATION_CONTAINER") != "1" || len(p.InitialProfiles) != 0 ||
			len(approved.CallLinks) != 0 || len(approved.GroupPublishers) != 0 {
			return work, errConfig
		}
	}
	if m.LegacyTrust {
		// This is a shape check only. A directly verified legacy device
		// need not have a visible cross-signing master. The actual dotted
		// pins are read later from the independently bound native store.
		placeholder.Devices = slices.Clone(placeholder.Devices)
		for i := range placeholder.Devices {
			if placeholder.Devices[i].Master == "" {
				placeholder.Devices[i].Master = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
			}
		}
	}
	if _, _, e = previewApprovalPlan(cfg, placeholder); e != nil {
		return work, e
	}
	work.approvals, work.profiles = approved, p
	return work, nil
}

// For a portal-bound profile, the independently approved route must
// use the same login, portal, peer and Matrix owner. Independent group
// publishers additionally need their own exact approval in that portal.
func initialPortalApproved(p initialProvisionPlan, approvals approvalPlan) bool {
	if p.PortalRoom == "" {
		return true
	}
	for _, route := range approvals.Routes {
		if route.Login != p.Login || route.Room != p.PortalRoom || route.User != p.PortalOwner ||
			route.Provider != p.PortalPeer || route.Group != (p.PortalRole != "dm") {
			continue
		}
		if p.PortalRole != "independent_group" {
			if route.Ghost == p.User {
				return true
			}
			continue
		}
		for _, publisher := range approvals.GroupPublishers {
			if publisher.Login == p.Login && publisher.Room == p.PortalRoom && publisher.Slot == route.Slot &&
				publisher.GroupJID == route.Provider && publisher.Ghost == p.User {
				return true
			}
		}
	}
	return false
}

// Only a uniquely prepared local device belonging to an already listed
// login and ghost may fill a group publisher's optional device selector.
// A configured explicit pin is never silently replaced.
func resolveWorkflowPublishers(c config, plan approvalPlan, preview bool) (approvalPlan, error) {
	next := plan
	next.GroupPublishers = append([]allowedGroupPublisher(nil), plan.GroupPublishers...)
	for i := range next.GroupPublishers {
		entry := &next.GroupPublishers[i]
		local, ok := migrationProfile(c, entry.Login, entry.Ghost)
		if !ok || local.Device == "" || (!preview && entry.MatrixDevice != "" && entry.MatrixDevice != local.Device) {
			return approvalPlan{}, errConfig
		}
		entry.MatrixDevice = local.Device
	}
	return next, nil
}

func storeApprovalsWithoutChange(path string, data []byte) error {
	if !absentFile(path) {
		old, e := readPrivateFile(path, 8<<20)
		if e != nil || !bytes.Equal(old, data) {
			return errConfig
		}
		return nil
	}
	return durablePrivateCreate(path, data)
}

type migrationWorkflowOps struct {
	migrate        func(context.Context, issuePlan, issueTarget, int) error
	initial        func(context.Context, initialProvisionPlan, int) error
	shadow         func(issuePlan, string) (config, error)
	approval       func(context.Context, config, deviceConfig, approvalPlan) ([]byte, error)
	legacyApproval func(context.Context, config, deviceConfig, issuePlan, approvalPlan) ([]byte, error)
	verify         func(context.Context, config, string, uint16) error
}

func standardMigrationOps() migrationWorkflowOps {
	return migrationWorkflowOps{
		migrate: prepareOneMigratedProfile,
		initial: func(ctx context.Context, p initialProvisionPlan, keys int) error {
			_, e := provisionInitialProfile(ctx, p, keys, nil)
			return e
		},
		shadow: makeShadowConfig, approval: newApprovalPolicy, verify: verifyCutover,
		legacyApproval: func(ctx context.Context, c config, d deviceConfig, p issuePlan, a approvalPlan) ([]byte, error) {
			return newLegacyMigrationPolicy(ctx, c, d, p, a, nil)
		},
	}
}

// prepareMigrationWorkflow stages all explicitly approved devices and a
// separate enabled configuration. It does not start a container, change
// the connector, or overwrite previously selected state. A restart may
// reuse exact completed stages only.
func prepareMigrationWorkflow(ctx context.Context, w migrationWorkflow, ops migrationWorkflowOps) error {
	if ctx == nil || ctx.Err() != nil || ops.migrate == nil || ops.initial == nil || ops.shadow == nil || ops.approval == nil || ops.verify == nil {
		return errConfig
	}
	lock, e := openSwitchLock(filepath.Join(w.plan.Directory, ".go-provisioning.lock"))
	if e != nil {
		return e
	}
	defer lock.Close()
	for _, target := range w.profiles.Profiles {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if e = ops.migrate(ctx, w.profiles, target, w.plan.Keys); e != nil {
			return e
		}
	}
	for _, target := range w.initial {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if e = ops.initial(ctx, target, w.plan.Keys); e != nil {
			return e
		}
	}
	sh, cerr := ops.shadow(w.profiles, w.shadow)
	if cerr != nil {
		return cerr
	}
	d, ok := migrationProfile(sh, w.plan.QueryLogin, w.plan.QueryGhost)
	if !ok {
		return errConfig
	}
	if e = writeGoConfig(w.shadow, sh, true); e != nil {
		return e
	}
	plan, e := resolveWorkflowPublishers(sh, w.approvals, false)
	if e != nil {
		return e
	}
	var approval []byte
	if w.plan.LegacyTrust {
		if ops.legacyApproval == nil {
			return errConfig
		}
		approval, e = ops.legacyApproval(ctx, sh, d, w.profiles, plan)
	} else {
		approval, e = ops.approval(ctx, sh, d, plan)
	}
	if e != nil {
		return e
	}
	if e = storeApprovalsWithoutChange(sh.ApprovalFile, approval); e != nil {
		return e
	}
	policy, e := parseInstalledPolicy(approval)
	if e != nil {
		return e
	}
	on, e := enabledCandidate(sh, policy)
	if e != nil {
		return e
	}
	if e = ops.verify(ctx, on, w.profiles.NativeState, on.ReplayRetentionDays); e != nil {
		return e
	}
	if _, e = verifyUnchangedApproval(sh, policy); e != nil {
		return e
	}
	return writeGoConfig(w.ready, on, true)
}

func prepareOneMigratedProfile(ctx context.Context, p issuePlan, target issueTarget, keys int) error {
	if _, e := issueReplacement(ctx, p, target); e != nil {
		return e
	}
	d, e := readIssuedProfile(p, target)
	if e != nil {
		return e
	}
	c := config{StateDir: p.GoState, Homeserver: p.Homeserver, ServerName: p.FocusServer}
	source, e := snapshotNativeRecovery(c, d, p.NativeState)
	if e != nil {
		return e
	}
	path := filepath.Join(deviceDirectory(c.StateDir, d), "verified-backup.json")
	if !absentFile(path) {
		lease, e := openStateLease(c.StateDir)
		if e != nil {
			return e
		}
		defer lease.Close()
		task, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		return inspectReplacementProfile(task, c, d, lease)
	}
	return provisionGoDeviceFrom(ctx, c, d, "existing", keys, func() ([]byte, error) {
		return readNativeRecovery(c, d, p.NativeState, source)
	})
}
