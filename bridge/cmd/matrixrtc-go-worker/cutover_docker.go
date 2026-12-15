//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

type dockerCutoverPlan struct {
	Project            string   `json:"compose_project"`
	ProjectDir         string   `json:"project_directory"`
	BaseFiles          []string `json:"base_compose_files"`
	OverlayPlan        string   `json:"overlay_plan_file"`
	NativeCoverage     string   `json:"native_coverage_file,omitempty"`
	ConfirmMaintenance bool     `json:"maintenance_window_confirmed"`
}

type cutoverReceipt struct {
	Version     int               `json:"version"`
	Plan        dockerCutoverPlan `json:"plan"`
	BaseSHA     string            `json:"base_sha256"`
	OverlaySHA  string            `json:"overlay_sha256"`
	Images      []legacyImagePin  `json:"legacy_images,omitempty"`
	RollbackSHA string            `json:"rollback_images_sha256,omitempty"`
}

type dockerRun func(context.Context, []string) ([]byte, error)

type dockerCutoverDriver struct {
	p       dockerCutoverPlan
	overlay composeCutoverPlan
	run     dockerRun
	receipt cutoverReceipt
	journal string
	group   uint32
}

var projectNamePattern = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,62}$")
var containerIDPattern = regexp.MustCompile("^[0-9a-f]{12,64}$")

type boundedComposeOutput struct{ buffer bytes.Buffer }

func (b *boundedComposeOutput) Write(p []byte) (int, error) {
	if len(p) > (2<<20)-b.buffer.Len() {
		return 0, errConfig
	}
	return b.buffer.Write(p)
}

func executeDockerCompose(ctx context.Context, args []string) ([]byte, error) {
	if len(args) == 0 {
		return nil, errConfig
	}
	if args[0] != "image" && args[0] != "container" {
		args = append([]string{"compose"}, args...)
	}
	cmd := exec.CommandContext(ctx, "docker", args...)
	var out boundedComposeOutput
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "COMPOSE_PROFILES=") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, "COMPOSE_PROFILES=")
	cmd.Stdout = &out
	cmd.Stderr = io.Discard // A resolved project may contain credentials.
	if e := cmd.Run(); e != nil {
		return nil, e
	}
	return out.buffer.Bytes(), nil
}

func fullDigest(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

func readDockerCutoverDriver(path string, run dockerRun) (*dockerCutoverDriver, error) {
	if run == nil {
		return nil, errConfig
	}
	raw, e := readPrivateFile(path, 16<<10)
	if e != nil {
		return nil, e
	}
	defer clear(raw)
	var p dockerCutoverPlan
	if strictjson.Decode(raw, &p, true) != nil || !p.ConfirmMaintenance || !projectNamePattern.MatchString(p.Project) ||
		!composeSafePath(p.ProjectDir) || !composeSafePath(p.OverlayPlan) || len(p.BaseFiles) == 0 || len(p.BaseFiles) > 8 {
		return nil, errConfig
	}
	exact, e := filepath.EvalSymlinks(p.ProjectDir)
	if e != nil || exact != p.ProjectDir {
		return nil, errConfig
	}
	seen := map[string]bool{}
	for _, file := range p.BaseFiles {
		if !composeSafePath(file) || !within(p.ProjectDir, file) || seen[file] || privateSafePath(file, false) != nil {
			return nil, errConfig
		}
		seen[file] = true
	}
	b, e := readPrivateFile(p.OverlayPlan, 16<<10)
	if e != nil {
		return nil, e
	}
	defer clear(b)
	var overlay composeCutoverPlan
	if strictjson.Decode(b, &overlay, true) != nil || seen[overlay.Output] || !composeSafePath(overlay.Output) ||
		!composeSafePath(overlay.ConfigDir) || filepath.Dir(overlay.Output) != overlay.ConfigDir {
		return nil, errConfig
	}
	c, e := loadConfig(filepath.Join(overlay.ConfigDir, "worker.json"))
	if e != nil || c.SocketPolicy == nil || c.SocketPolicy.BridgeUID != overlay.ConnectorUID {
		return nil, errConfig
	}
	if p.NativeCoverage != "" && p.NativeCoverage != filepath.Join(overlay.ConfigDir, "native-migration-coverage.json") {
		return nil, errConfig
	}
	if overlay.Detached != nil && (overlay.Detached.Project != p.Project || p.NativeCoverage == "") {
		return nil, errConfig
	}
	return &dockerCutoverDriver{p: p, overlay: overlay, run: run, group: c.SocketPolicy.GroupID,
		journal: filepath.Join(overlay.ConfigDir, "go-cutover-journal.json")}, nil
}

func (d *dockerCutoverDriver) compose(ctx context.Context, goMode bool, tail ...string) ([]byte, error) {
	args := []string{"--project-directory", d.p.ProjectDir, "--project-name", d.p.Project}
	for _, path := range d.p.BaseFiles {
		args = append(args, "-f", path)
	}
	if goMode {
		args = append(args, "-f", d.overlay.Output)
	}
	args = append(args, tail...)
	return d.run(ctx, args)
}

func (d *dockerCutoverDriver) runningContainer(ctx context.Context, goMode bool, name string) (string, error) {
	raw, e := d.compose(ctx, goMode, "ps", "--status", "running", "--quiet", name)
	if e != nil {
		return "", e
	}
	list := strings.TrimSpace(string(raw))
	if list != "" && !containerIDPattern.MatchString(list) {
		return "", errConfig
	}
	return list, nil
}

func (d *dockerCutoverDriver) running(ctx context.Context, goMode bool, name string) (bool, error) {
	list, e := d.runningContainer(ctx, goMode, name)
	return list != "", e
}

func (d *dockerCutoverDriver) nativeStopped(ctx context.Context) bool {
	for _, name := range []string{nativeWorkerName, nativeProvisionerName} {
		active, e := d.running(ctx, false, name)
		if e != nil || active {
			return false
		}
	}
	return true
}

// This reads only the existing connector process table inside the selected
// container, not its environment, configs, or messages.
const effectiveConnectorUID = `for p in /proc/[0-9]*; do
    [ -r "$p/cmdline" ] && [ -r "$p/comm" ] || continue
    program=$(tr '\000' '\n' 2>/dev/null < "$p/cmdline" | head -n 1) || continue
    case "$program" in /usr/bin/mautrix-whatsapp|mautrix-whatsapp) ;; *) continue ;; esac
    IFS= read -r comm < "$p/comm" || continue
    case "$comm" in mautrix-whatsap|mautrix-whatsapp) ;; *) continue ;; esac
    awk '$1 == "Uid:" {print $3; exit}' "$p/status"
done`

func (d *dockerCutoverDriver) connectorUID(ctx context.Context, goMode bool) bool {
	b, e := d.compose(ctx, goMode, "exec", "-T", "--user", "0", connectorName, "sh", "-c", effectiveConnectorUID)
	return e == nil && strings.TrimSpace(string(b)) == strconv.FormatUint(uint64(d.overlay.ConnectorUID), 10)
}

func (d *dockerCutoverDriver) checkModel(ctx context.Context) error {
	if !absentFile(d.journal) || !absentFile(d.journal+".activated") || !absentFile(d.journal+".restored") {
		return errConfig
	}
	overlay, e := readPrivateFile(d.overlay.Output, 128<<10)
	if e != nil {
		return e
	}
	want, e := cutoverComposeDocument(d.overlay, false)
	if e != nil || !bytes.Equal(bytes.TrimSpace(overlay), bytes.TrimSpace(want)) {
		return errConfig
	}
	base, e := d.compose(ctx, false, "config", "--format", "json")
	if e != nil {
		return e
	}
	expected, e := readPrivateFile(d.overlay.ResolvedBase, 2<<20)
	if e != nil || !bytes.Equal(bytes.TrimSpace(expected), bytes.TrimSpace(base)) {
		return errConfig
	}
	d.receipt = cutoverReceipt{Version: 2, Plan: d.p, BaseSHA: fullDigest(bytes.TrimSpace(base)), OverlaySHA: fullDigest(bytes.TrimSpace(overlay))}
	return nil
}

func (d *dockerCutoverDriver) checkImage(ctx context.Context) error {
	hash, e := matchWorkerArtifact(d.overlay.ArtifactDir)
	if e != nil {
		return e
	}
	image := goWorkerName + ":sha256-" + hash
	raw, e := d.run(ctx, []string{"image", "inspect", "--format", "{{index .Config.Labels \"org.opencontainers.image.revision\"}}", image})
	if e != nil || strings.TrimSpace(string(raw)) != hash {
		return errConfig
	}
	return nil
}

func (d *dockerCutoverDriver) check(ctx context.Context) error {
	if e := d.checkModel(ctx); e != nil {
		return e
	}
	if e := d.checkNativeCoverage(ctx); e != nil {
		return e
	}
	for _, name := range []string{connectorName, nativeProvisionerName, nativeWorkerName} {
		if yes, e := d.running(ctx, false, name); e != nil || !yes {
			return errConfig
		}
	}
	if active, e := d.running(ctx, true, goWorkerName); e != nil || active || !d.connectorUID(ctx, false) {
		return errConfig
	}
	if e := d.checkImage(ctx); e != nil {
		return e
	}
	return d.pinLegacyImages(ctx)
}

func buildGoCutoverImage(ctx context.Context, path string) error {
	d, e := readDockerCutoverDriver(path, executeDockerCompose)
	if e != nil {
		return e
	}
	if e = d.checkModel(ctx); e != nil {
		return e
	}
	if d.checkImage(ctx) == nil {
		return nil
	}
	if _, e = d.compose(ctx, true, "build", goWorkerName); e != nil {
		return e
	}
	return d.checkImage(ctx)
}

func (d *dockerCutoverDriver) reserve(ctx context.Context) error {
	if ctx.Err() != nil || d.receipt.Version != 2 || d.receipt.RollbackSHA == "" {
		return errConfig
	}
	if _, e := d.verifiedRollbackInvoker(ctx); e != nil {
		return e
	}
	if e := d.verifyLegacyImagesRunning(ctx); e != nil {
		return e
	}
	payload, e := json.Marshal(d.receipt)
	if e != nil {
		return e
	}
	return durablePrivateCreate(d.journal, payload)
}

func (d *dockerCutoverDriver) stopNativeConnector(ctx context.Context) error {
	_, e := d.compose(ctx, false, "stop", "--timeout", "55", connectorName)
	return e
}
func (d *dockerCutoverDriver) stopNativeProvisioner(ctx context.Context) error {
	_, e := d.compose(ctx, false, "stop", "--timeout", "20", nativeProvisionerName)
	return e
}
func (d *dockerCutoverDriver) stopNativeWorker(ctx context.Context) error {
	_, e := d.compose(ctx, false, "stop", "--timeout", "60", nativeWorkerName)
	return e
}
func (d *dockerCutoverDriver) startGoWorker(ctx context.Context) error {
	active, e := d.running(ctx, false, connectorName)
	if e != nil || active || !d.nativeStopped(ctx) {
		return errConfig
	}
	// A legacy provisioner can complete another identity after preflight.
	// Recheck once its writers are confirmed stopped and before starting Go.
	if e = d.checkNativeCoverage(ctx); e != nil {
		return e
	}
	_, e = d.compose(ctx, true, "up", "--detach", "--no-build", "--pull", "never", "--no-deps", "--wait", "--wait-timeout", "100", goWorkerName)
	return e
}
func (d *dockerCutoverDriver) verifyGoWorker(ctx context.Context) error {
	_, e := d.compose(ctx, true, "exec", "-T", goWorkerName, "/usr/local/bin/mautrix-whatsapp-call-worker", "cutover-ready")
	return e
}
func (d *dockerCutoverDriver) startGoConnector(ctx context.Context) error {
	_, e := d.compose(ctx, true, "up", "--detach", "--no-build", "--pull", "never", "--no-deps", "--wait", "--wait-timeout", "60", connectorName)
	return e
}

const verifyConnectorSocket = `p=/run/mautrix-whatsapp-call/worker.sock
test -S "$p" && test -r "$p" && test -w "$p"`

func (d *dockerCutoverDriver) connectorSocket(ctx context.Context, goMode bool) error {
	if !d.connectorUID(ctx, goMode) {
		return errConfig
	}
	user := strconv.FormatUint(uint64(d.overlay.ConnectorUID), 10) + ":" + strconv.FormatUint(uint64(d.group), 10)
	_, e := d.compose(ctx, goMode, "exec", "-T", "--user", user, connectorName, "sh", "-ec", verifyConnectorSocket)
	return e
}

func (d *dockerCutoverDriver) verifyGoConnector(ctx context.Context) error {
	if e := d.verifyGoWorker(ctx); e != nil {
		return e
	}
	if !d.nativeStopped(ctx) {
		return errConfig
	}
	return d.connectorSocket(ctx, true)
}

func (d *dockerCutoverDriver) activated(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return durablePrivateCreate(d.journal+".activated", []byte(d.receipt.OverlaySHA+"\n"))
}

func (d *dockerCutoverDriver) restoreNative(ctx context.Context) error {
	raw, e := d.compose(ctx, false, "config", "--format", "json")
	if e != nil || fullDigest(bytes.TrimSpace(raw)) != d.receipt.BaseSHA {
		return errConfig
	}
	overlay, e := readPrivateFile(d.overlay.Output, 128<<10)
	if e != nil || fullDigest(bytes.TrimSpace(overlay)) != d.receipt.OverlaySHA {
		return errConfig
	}
	startNative, e := d.verifiedRollbackInvoker(ctx)
	if e != nil {
		return e
	}
	if _, e = d.compose(ctx, true, "stop", "--timeout", "55", connectorName); e != nil {
		return e
	}
	if _, e = d.compose(ctx, true, "stop", "--timeout", "60", goWorkerName); e != nil {
		return e
	}
	if active, e := d.running(ctx, true, goWorkerName); e != nil || active {
		return errConfig
	}
	if _, e = startNative("up", "--detach", "--no-build", "--pull", "never", "--no-deps", "--wait", "--wait-timeout", "90", nativeWorkerName, nativeProvisionerName); e != nil {
		return e
	}
	if _, e = startNative("up", "--detach", "--no-build", "--pull", "never", "--no-deps", "--wait", "--wait-timeout", "60", connectorName); e != nil {
		return e
	}
	if e = d.verifyLegacyImagesRunning(ctx); e != nil {
		return e
	}
	if _, e = d.compose(ctx, false, "exec", "-T", nativeWorkerName, "/usr/local/bin/mautrix-whatsapp-call-worker", "healthcheck"); e != nil {
		return e
	}
	if d.overlay.Detached != nil {
		if !d.connectorUID(ctx, false) {
			return errConfig
		}
		_, e = d.compose(ctx, false, "exec", "-T", connectorName, "sh", "-ec",
			"test -r /data/config.yaml && test ! -e /run/mautrix-whatsapp-call/worker.sock")
		return e
	}
	return d.connectorSocket(ctx, false)
}

func (d *dockerCutoverDriver) restored(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return durablePrivateCreate(d.journal+".restored", []byte(d.receipt.BaseSHA+"\n"))
}

func (d *dockerCutoverDriver) rollback(ctx context.Context) error {
	body, e := readPrivateFile(d.journal, 32<<10)
	if e != nil {
		return e
	}
	defer clear(body)
	if strictjson.Decode(body, &d.receipt, true) != nil || (d.receipt.Version != 1 && d.receipt.Version != 2) || !absentFile(d.journal+".restored") {
		return errConfig
	}
	want, e := json.Marshal(d.receipt.Plan)
	if e != nil {
		return e
	}
	got, e := json.Marshal(d.p)
	if e != nil || !bytes.Equal(want, got) {
		return errConfig
	}
	if e = d.restoreNative(ctx); e != nil {
		return errCutoverRollback
	}
	return d.restored(ctx)
}

func runDockerCutover(ctx context.Context, path string, rollback bool) error {
	d, e := readDockerCutoverDriver(path, executeDockerCompose)
	if e != nil {
		return e
	}
	// Atomic state ownership: an online Go worker's device lease is distinct
	// and is not held while Compose starts or stops a service.
	p := filepath.Join(d.overlay.ConfigDir, ".go-cutover-operation.lock")
	fd, e := openSwitchLock(p)
	if e != nil {
		return e
	}
	defer fd.Close()
	if rollback {
		return d.rollback(ctx)
	}
	return performGoCutover(ctx, d)
}

func openSwitchLock(path string) (*os.File, error) {
	if privateDir(filepath.Dir(path), false) != nil {
		return nil, errConfig
	}
	fd, e := unix.Open(path, unix.O_CREAT|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0600)
	if e != nil {
		return nil, errConfig
	}
	file := os.NewFile(uintptr(fd), "Go cutover operation lock")
	var opened, current unix.Stat_t
	if unix.Fstat(fd, &opened) != nil || opened.Uid != uint32(os.Geteuid()) ||
		opened.Mode&unix.S_IFMT != unix.S_IFREG || opened.Mode&0077 != 0 ||
		unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) != nil ||
		unix.Lstat(path, &current) != nil || opened.Dev != current.Dev || opened.Ino != current.Ino {
		file.Close()
		return nil, errConfig
	}
	return file, nil
}
