//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/leave"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/replay"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
	"go.mau.fi/util/dbutil"
	"golang.org/x/sys/unix"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"

	_ "github.com/mattn/go-sqlite3"
)

type stateLease struct {
	file   *os.File
	active atomic.Bool
}

func openStateLease(dir string) (*stateLease, error) {
	if privateDir(dir, false) != nil || !absentFile(filepath.Join(dir, "identities")) ||
		!absentFile(filepath.Join(dir, ".autoprovision.lock")) {
		return nil, errConfig
	}
	p := filepath.Join(dir, "go-worker.lock")
	fd, e := unix.Open(p, unix.O_CREAT|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0600)
	if e != nil {
		return nil, errConfig
	}
	f := os.NewFile(uintptr(fd), "Go MatrixRTC state lock")
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
		}
	}()
	var info, current unix.Stat_t
	if unix.Fstat(fd, &info) != nil || info.Uid != uint32(os.Geteuid()) || info.Mode&unix.S_IFMT != unix.S_IFREG ||
		info.Mode&0077 != 0 || unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) != nil ||
		unix.Lstat(p, &current) != nil || current.Dev != info.Dev || current.Ino != info.Ino {
		return nil, errConfig
	}
	l := &stateLease{file: f}
	l.active.Store(true)
	ok = true
	return l, nil
}
func (l *stateLease) Live() bool { return l != nil && l.active.Load() }
func (l *stateLease) Close() error {
	if l == nil || !l.active.Swap(false) {
		return nil
	}
	return l.file.Close()
}

func deviceDirectory(root string, d deviceConfig) string {
	hash := sha256.Sum256([]byte(d.User + "\x00" + d.Device))
	return filepath.Join(root, "devices", hex.EncodeToString(hash[:]))
}

type profileResources struct {
	db      *sql.DB
	profile *prepared.GoDeviceProfile
	legacy  *leave.Journal
	slots   *workeripc.SlotJournal
	runtime *workeripc.GoProfileRuntime
	backup  *signallingBackupActor
}

func (p *profileResources) close() error {
	var e error
	if p.runtime != nil {
		e = errors.Join(e, p.runtime.Close())
	}
	p.backup.Close()
	if p.slots != nil {
		e = errors.Join(e, p.slots.Close())
	}
	if p.legacy != nil {
		e = errors.Join(e, p.legacy.Close())
	}
	if p.profile != nil {
		p.profile.Close()
	}
	if p.db != nil {
		e = errors.Join(e, p.db.Close())
	}
	return e
}

func openProfile(task, life context.Context, c config, d deviceConfig, lease *stateLease,
	pins *policyStore, replayed *replay.Store, reg *workeripc.GoProfileRegistry) (*profileResources, error) {
	p := &profileResources{}
	ok := false
	defer func() {
		if !ok {
			_ = p.close()
		}
	}()
	deviceDir := deviceDirectory(c.StateDir, d)
	if e := privateDir(deviceDir, false); e != nil {
		return nil, e
	}
	if e := bindDeviceDirectory(deviceDir, d, false); e != nil {
		return nil, e
	}
	dbFile, e := secureDBPath(deviceDir, false)
	if e != nil {
		return nil, e
	}
	dsn := url.URL{Scheme: "file", Path: dbFile, RawQuery: "mode=rw&_busy_timeout=5000&_foreign_keys=on"}
	p.db, e = sql.Open("sqlite3", dsn.String())
	if e != nil {
		return nil, errConfig
	}
	p.db.SetMaxOpenConns(1)
	db, e := dbutil.NewWithDB(p.db, "sqlite3")
	if e != nil {
		return nil, errConfig
	}
	auth, enroll, release, e := openEnrollmentInputs(c, d, lease, db)
	if e != nil {
		return nil, e
	}
	defer release()
	p.profile, e = prepared.OpenDeviceProfile(task, auth, enroll)
	if e != nil {
		return nil, e
	}
	if d.InitialOnly {
		p.backup, e = startSignallingBackup(task, life, c.StateDir, deviceDir, p.profile, auth, lease)
	} else {
		p.backup, e = startMigratedSignallingBackup(task, life, deviceDir, p.profile, auth, lease)
	}
	if e != nil {
		return nil, e
	}
	p.legacy, e = leave.Open(deviceDir, lease.Live)
	if e != nil {
		return nil, e
	}
	p.slots, e = workeripc.OpenSlotJournal(filepath.Join(deviceDir, "owned-slots"), func(user string) bool {
		return user == d.User && lease.Live() && p.profile.Live()
	})
	if e != nil {
		return nil, e
	}
	state := mautrix.NewMemoryStateStore().(crypto.StateStore)
	var group workeripc.GoProfileGroupOperatorFactory
	if c.EnableGroups {
		group = reg.ProfiledGroupOperator(pins.authorizeGroupPublisher)
		if group == nil {
			return nil, errConfig
		}
	}
	p.runtime, e = workeripc.OpenGoProfileRuntime(task, life, workeripc.GoProfileRuntimeConfig{
		Profile: p.profile, ValidatedDevices: profileDevicePolicy{pins: pins, scope: legacyDeviceScope{Login: d.Login, Ghost: d.User}}, State: state, Replay: replayed, LegacyLeave: p.legacy,
		Slots: p.slots, SlotBackend: auth, DeviceInboxDir: filepath.Join(deviceDir, "device-inbox"), FFmpeg: c.FFmpeg,
		Authorize: func(ctx context.Context, route workeripc.BridgeRoomRoute) (workeripc.GoBridgeRoomGrant, error) {
			return pins.authorizeProfileRoute(ctx, route, p.profile)
		}, GroupOperator: group,
	})
	if e != nil {
		return nil, e
	}
	ok = true
	return p, nil
}

func healthcheck(ctx context.Context, path string) error {
	return probeGateway(ctx, path, "health", "pong")
}

func probeGateway(ctx context.Context, path, callID, response string) error {
	if !filepath.IsAbs(path) {
		return errConfig
	}
	stream, e := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if e != nil {
		return e
	}
	defer stream.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = stream.SetDeadline(deadline)
	}
	if e = rtcwire.Write(stream, rtcwire.Message{Type: "ping", CallID: callID}); e != nil {
		return e
	}
	reply, e := rtcwire.Read(stream)
	if e != nil || reply.Type != response || reply.CallID != callID {
		return errConfig
	}
	return nil
}

func configuredHealthSocket(configPath, envSocket string) (string, error) {
	if configPath == "" {
		if !filepath.IsAbs(envSocket) || filepath.Clean(envSocket) != envSocket {
			return "", errConfig
		}
		return envSocket, nil
	}
	c, e := loadConfig(configPath)
	if e != nil || (envSocket != "" && envSocket != c.Socket) {
		return "", errConfig
	}
	return c.Socket, nil
}

func run() error {
	if len(os.Args) == 2 && os.Args[1] == "wire-self-test" {
		return workeripc.WireSelfTest(context.Background())
	}

	if len(os.Args) == 2 && os.Args[1] == "tls-self-test" {
		return workeripc.CheckTLSDefaultPolicy(context.Background())
	}

	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		socket, e := configuredHealthSocket(os.Getenv("RTC_GO_WORKER_CONFIG"), os.Getenv("RTC_WORKER_SOCKET"))
		if e != nil {
			return e
		}
		return healthcheck(ctx, socket)
	}
	if len(os.Args) == 2 && os.Args[1] == "cutover-ready" {
		path := os.Getenv("RTC_GO_WORKER_CONFIG")
		socket, e := configuredHealthSocket(path, os.Getenv("RTC_WORKER_SOCKET"))
		if e != nil {
			return e
		}
		c, e := loadConfig(path)
		if e != nil || !c.EnableCalls {
			return errConfig
		}
		ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		return probeGateway(ctx, socket, workeripc.CutoverReadinessID, rtcwire.IncomingReady)
	}
	flags := flag.NewFlagSet("matrixrtc-go-worker", flag.ContinueOnError)
	path := flags.String("config", os.Getenv("RTC_GO_WORKER_CONFIG"), "private Go RTC worker configuration file")
	check := flags.Bool("check-config", false, "validate files without opening profiles or listening")
	preparationOverlayPath := flags.String("prepare-provisioning-overlay", "", "render an opt-in Go migration preparation container")
	migrationWorkflowPath := flags.String("prepare-go-migration", "", "stage private profiles and a verified Go migration configuration without switching services")
	freshWorkflowPath := flags.String("prepare-fresh-go-install", "", "stage new Go-only calling profiles and verify their configuration without starting services")
	buildCutoverPath := flags.String("build-cutover-image", "", "prebuild the pinned Go worker image without starting services")
	applyCutoverPath := flags.String("apply-go-cutover", "", "switch an existing installation during an explicit maintenance window")
	rollbackCutoverPath := flags.String("rollback-go-cutover", "", "restore native services from the exact recorded cutover plan")
	cutoverComposePath := flags.String("prepare-cutover-overlay", "", "render a new verified local Go connector overlay without starting services")
	discoveryPath := flags.String("discover-provisioning-portals", "", "write a private, read-only inventory of eligible WhatsApp portals")
	initialPlanPath := flags.String("prepare-initial-profile", "", "provision a new exclusively reserved ghost into private Go state")
	issuePlanPath := flags.String("issue-migration-device", "", "private exact native identity plan for a new Go device")
	approvalPlanPath := flags.String("prepare-approval", "", "create a new private approval file from independently pinned Matrix master keys")
	shadowPlanPath := flags.String("prepare-shadow-config", "", "create a disabled Go worker configuration from completed issuance profiles")
	shadowOutput := flags.String("output", "", "new private file for the generated Go worker configuration")
	checkMigration := flags.Bool("check-migration", false, "verify one native fallback's local readiness without reading its secrets")
	checkCutover := flags.Bool("check-cutover", false, "verify prepared Go identities and the common replay directory without switching any service")
	enabledOutput := flags.String("prepare-enabled-config", "", "write a different Go-only configuration after checking cutover readiness")
	nativeRetention := flags.Uint("native-replay-retention-days", 0, "exact running native worker replay retention for check-cutover")
	fallback := flags.String("native-state-dir", "", "separate existing native worker state, used read-only during migration")
	provision := flags.Bool("provision", false, "explicitly prepare one existing dedicated Go Matrix login")
	login := flags.String("login", "", "exact connector login to provision")
	ghost := flags.String("ghost", "", "exact existing Matrix user to provision")
	recovery := flags.String("recovery-file", "", "private recovery credential file")
	recoveryKind := flags.String("recovery-kind", "", "key, passphrase, or existing (default for native migration)")
	otks := flags.Int("otk-target", 25, "initial signed one-time key target")
	if e := flags.Parse(os.Args[1:]); e != nil {
		return e
	}
	if flags.NArg() != 0 {
		return errConfig
	}
	if *preparationOverlayPath != "" {
		bad := false
		flags.Visit(func(f *flag.Flag) {
			if f.Name != "prepare-provisioning-overlay" {
				bad = true
			}
		})
		if bad {
			return errConfig
		}
		if e := preparePreparationOverlay(*preparationOverlayPath); e != nil {
			return e
		}
		_, e := fmt.Fprintln(os.Stdout, "Prepared a disabled-by-default Go provisioning overlay.")
		return e
	}
	if *migrationWorkflowPath != "" || *freshWorkflowPath != "" {
		mode, plan := "prepare-go-migration", *migrationWorkflowPath
		clean := *freshWorkflowPath != ""
		if clean {
			mode, plan = "prepare-fresh-go-install", *freshWorkflowPath
		}
		invalid := false
		flags.Visit(func(f *flag.Flag) {
			if f.Name != mode {
				invalid = true
			}
		})
		if invalid {
			return errConfig
		}
		task, stop := context.WithTimeout(context.Background(), 15*time.Minute)
		defer stop()
		if !clean {
			if e := maybeDiscoverLegacyPlans(task, plan); e != nil {
				return e
			}
		}
		// A diagnostic run can read source state, never provision a device.
		if os.Getenv("RTC_LEGACY_DISCOVERY_READ_ONLY") == "1" {
			return nil
		}
		work, e := readGoPreparation(plan, clean)
		if e != nil {
			return e
		}
		ops := standardMigrationOps()
		if clean {
			ops.verify = verifyFreshGoInstall
		}
		if e = prepareMigrationWorkflow(task, work, ops); e != nil {
			return e
		}
		_, e = fmt.Fprintln(os.Stdout, "Verified private Go configuration:", work.ready, "No running services were switched.")
		return e
	}
	for _, transition := range []struct{ flag, path, notice string }{
		{"build-cutover-image", *buildCutoverPath, "Verified the local Go worker image. No services were switched."},
		{"apply-go-cutover", *applyCutoverPath, "The connector is using the verified Go worker and the original replay ledger."},
		{"rollback-go-cutover", *rollbackCutoverPath, "The native connector route and services were restored and verified."},
	} {
		if transition.path == "" {
			continue
		}
		invalid := false
		flags.Visit(func(f *flag.Flag) {
			if f.Name != transition.flag {
				invalid = true
			}
		})
		if invalid {
			return errConfig
		}
		life, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		task, stop := context.WithTimeout(life, 5*time.Minute)
		defer stop()
		var e error
		if transition.flag == "build-cutover-image" {
			e = buildGoCutoverImage(task, transition.path)
		} else {
			e = runDockerCutover(task, transition.path, transition.flag == "rollback-go-cutover")
		}
		if e != nil {
			return e
		}
		_, e = fmt.Fprintln(os.Stdout, transition.notice)
		return e
	}
	if *cutoverComposePath != "" {
		invalid := false
		flags.Visit(func(f *flag.Flag) {
			if f.Name != "prepare-cutover-overlay" {
				invalid = true
			}
		})
		if invalid {
			return errConfig
		}
		if e := prepareCutoverCompose(*cutoverComposePath); e != nil {
			return e
		}
		_, e := fmt.Fprintln(os.Stdout, "Prepared a separate Go connector overlay. No services were switched.")
		return e
	}
	if *discoveryPath != "" {
		if flags.NFlag() != 1 {
			return errConfig
		}
		plan, err := readPortalDiscoveryPlan(*discoveryPath)
		if err != nil {
			return err
		}
		task, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		report, err := discoverPortals(task, plan, nil)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(os.Stdout, "Private portal inventory saved: %d eligible, %d unreadable. No devices or routes were changed.\n", len(report.Portals), report.Unreadable)
		return err
	}
	if *initialPlanPath != "" {
		invalid := false
		flags.Visit(func(f *flag.Flag) {
			if f.Name != "prepare-initial-profile" && f.Name != "otk-target" {
				invalid = true
			}
		})
		if invalid {
			return errConfig
		}
		plan, err := readInitialProvisionPlan(*initialPlanPath)
		if err != nil {
			return err
		}
		task, stop := context.WithTimeout(context.Background(), 3*time.Minute)
		defer stop()
		path, err := provisionInitialProfile(task, plan, *otks, nil)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(os.Stdout, "Prepared private Go device profile:", path)
		return err
	}
	if *shadowPlanPath != "" {
		if *enabledOutput != "" || *issuePlanPath != "" || *approvalPlanPath != "" || *check || *checkMigration || *checkCutover ||
			*provision || *fallback != "" || *recovery != "" || *nativeRetention != 0 || *login != "" || *ghost != "" || *shadowOutput == "" {
			return errConfig
		}
		plan, e := readIssuePlan(*shadowPlanPath)
		if e != nil {
			return e
		}
		return prepareShadowConfig(plan, *shadowOutput)
	}
	if *shadowOutput != "" {
		return errConfig
	}
	if *issuePlanPath != "" {
		if *enabledOutput != "" || *approvalPlanPath != "" || *check || *checkMigration || *checkCutover || *provision || *fallback != "" || *recovery != "" || *nativeRetention != 0 ||
			*login == "" || *ghost == "" {
			return errConfig
		}
		plan, e := readIssuePlan(*issuePlanPath)
		if e != nil {
			return e
		}
		for _, target := range plan.Profiles {
			if target.Login != *login || target.User != *ghost {
				continue
			}
			task, stop := context.WithTimeout(context.Background(), 45*time.Second)
			defer stop()
			path, e := issueReplacement(task, plan, target)
			if e != nil {
				return e
			}
			_, e = fmt.Fprintln(os.Stdout, "Dedicated Go device profile:", path)
			return e
		}
		return errConfig
	}
	c, e := loadConfig(*path)
	if e != nil {
		return e
	}
	if e = workeripc.CheckTLSDefaultPolicy(context.Background()); e != nil {
		return e
	}
	if *approvalPlanPath != "" {
		if *enabledOutput != "" || *check || *checkMigration || *checkCutover || *provision || *fallback != "" || *recovery != "" || *nativeRetention != 0 {
			return errConfig
		}
		target, found := migrationProfile(c, *login, *ghost)
		if !found {
			return errConfig
		}
		plan, e := readApprovalPlan(*approvalPlanPath)
		if e != nil {
			return e
		}
		task, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		return prepareApprovalPolicy(task, c, target, plan)
	}
	if *checkCutover || *enabledOutput != "" {
		if (*checkCutover && *enabledOutput != "") || *check || *checkMigration || *provision || *fallback == "" ||
			*recovery != "" || *login != "" || *ghost != "" || *nativeRetention == 0 || *nativeRetention > 3650 {
			return errConfig
		}
		if *enabledOutput != "" {
			task, stop := context.WithTimeout(context.Background(), 5*time.Minute)
			defer stop()
			return prepareEnabledConfig(task, c, *path, *enabledOutput, *fallback, uint16(*nativeRetention))
		}
		if e := verifyCutover(context.Background(), c, *fallback, uint16(*nativeRetention)); e != nil {
			return e
		}
		_, e := fmt.Fprintln(os.Stdout, "Prepared Go device identities and the common replay barrier verified. No services were switched.")
		return e
	}
	if *nativeRetention != 0 {
		return errConfig
	}
	if *checkMigration || *fallback != "" {
		if *check || *fallback == "" || (*checkMigration == *provision) || *recovery != "" {
			return errConfig
		}
		target, ok := migrationProfile(c, *login, *ghost)
		if !ok {
			return errConfig
		}
		source, e := snapshotNativeRecovery(c, target, *fallback)
		if e != nil {
			return e
		}
		if *checkMigration {
			_, e := fmt.Fprintln(os.Stdout, "Native fallback identity is ready for recovery into a separately approved Go device.")
			return e
		}
		kind := *recoveryKind
		if kind == "" {
			kind = "existing"
		}
		return provisionGoDeviceFrom(context.Background(), c, target, kind, *otks, func() ([]byte, error) {
			return readNativeRecovery(c, target, *fallback, source)
		})
	}
	if *provision {
		if *check || *recovery == "" {
			return errConfig
		}
		kind := *recoveryKind
		if kind == "" {
			kind = "key"
		}
		return provisionGoDevice(context.Background(), c, *login, *ghost, *recovery, kind, *otks)
	}
	policy, e := readPolicy(c.ApprovalFile)
	if e != nil {
		return e
	}
	if c.EnableGroups && len(policy.publishers) == 0 {
		return errConfig
	}
	if *check {
		return nil
	}
	if e = privateDir(c.StateDir, false); e != nil {
		return e
	}
	if e = workeripc.CheckWorkerSocketDirectory(c.Socket, c.SocketPolicy); e != nil {
		return e
	}
	lease, e := openStateLease(c.StateDir)
	if e != nil {
		return e
	}
	defer lease.Close()
	life, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if !c.EnableCalls {
		return workeripc.ServeWorkerSocket(life, c.Socket, c.SocketPolicy, workeripc.Frontend{}, 64)
	}
	dir, retention, e := replayInputs(c)
	if e != nil {
		return e
	}
	replayed, e := replay.OpenExisting(dir, retention)
	if e != nil {
		return e
	}
	defer replayed.Close()
	var pins policyStore
	pins.current.Store(policy)
	go pins.watch(life, c.ApprovalFile)
	reg := workeripc.NewGoProfileRegistry()
	resources := make([]*profileResources, 0, len(c.Profiles))
	defer func() {
		stop()
		_ = reg.Close()
		for _, p := range resources {
			_ = p.close()
		}
	}()
	for _, d := range c.Profiles {
		task, cancel := context.WithTimeout(life, 20*time.Second)
		p, e := openProfile(task, life, c, d, lease, &pins, replayed, reg)
		cancel()
		if e != nil {
			return e
		}
		resources = append(resources, p)
		if e = reg.Add(d.Login, p.runtime); e != nil {
			return e
		}
	}
	return workeripc.ServeWorkerSocket(life, c.Socket, c.SocketPolicy, workeripc.Frontend{
		CallsEnabled: true, Backend: reg,
		CutoverReady: func() bool {
			return lease.Live() && life.Err() == nil && verifyCutoverCoverage(c, pins.current.Load()) == nil && reg.AllProfilesReady(len(c.Profiles))
		},
	}, 64)
}

func main() {
	if e := run(); e != nil {
		for _, public := range []error{errCutoverPreflight, errCutoverRecovered, errCutoverRollback, focus.ErrDedicatedAppserviceLoginUnsupported} {
			if errors.Is(e, public) {
				_, _ = fmt.Fprintln(os.Stderr, public.Error())
				os.Exit(1)
			}
		}
		var legacy *legacyPreparationProblem
		if errors.As(e, &legacy) {
			_, _ = fmt.Fprintln(os.Stderr, legacy.Error())
			os.Exit(1)
		}
		// SDK path, remote URLs, Matrix IDs and credentials stay in local
		// state, not in command output or system service logs.
		_, _ = fmt.Fprintln(os.Stderr, "Go MatrixRTC worker could not complete the requested operation.")
		os.Exit(1)
	}
}
