//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
)

// Use a non-root socket group even when the WSL build runs as root.
func fixtureSocketGroup(t *testing.T, runtimeDir string) int {
	t.Helper()
	if group := os.Getegid(); group != 0 {
		return group
	}
	const group = 29319
	if err := os.Chown(runtimeDir, -1, group); err != nil {
		t.Fatalf("set synthetic socket directory group: %v", err)
	}
	return group
}

func TestGoCutoverOverlayChangesOnlyTheSelectedConnectorSocket(t *testing.T) {
	base := t.TempDir()
	p := composeCutoverPlan{ResolvedBase: filepath.Join(base, "resolved.json"), RuntimeDir: filepath.Join(base, "run"),
		NativeState: filepath.Join(base, "native"), GoState: filepath.Join(base, "go-state"), ConfigDir: filepath.Join(base, "go-config"),
		ArtifactDir: filepath.Join(base, "artifact"), ConnectorUID: uint32(os.Geteuid() + 123)}
	p.Output = filepath.Join(p.ConfigDir, "go-cutover.json")
	for _, dir := range []string{p.NativeState, p.GoState, p.ConfigDir, p.ArtifactDir, filepath.Join(p.NativeState, "seen-calls"), filepath.Join(p.ArtifactDir, "go-runtime", "worker")} {
		if e := os.MkdirAll(dir, 0700); e != nil {
			t.Fatal(e)
		}
	}
	if e := os.Mkdir(p.RuntimeDir, 0710); e != nil {
		t.Fatal(e)
	}
	write := func(path string, data []byte, mode os.FileMode) {
		t.Helper()
		if e := os.WriteFile(path, data, mode); e != nil {
			t.Fatal(e)
		}
	}
	jsonFile := func(path string, doc any) {
		t.Helper()
		b, e := json.Marshal(doc)
		if e != nil {
			t.Fatal(e)
		}
		write(path, b, 0600)
	}
	socketGroup := fixtureSocketGroup(t, p.RuntimeDir)
	gid := strconv.Itoa(socketGroup)
	owner := strconv.Itoa(os.Geteuid()) + ":" + gid
	c := config{StateDir: goStateMount, Socket: goSocketMount + "/worker.sock",
		SocketPolicy: &workeripc.LocalWorkerSocketPolicy{GroupID: uint32(socketGroup), BridgeUID: p.ConnectorUID},
		EnableCalls:  true, ApprovalFile: goConfigMount + "/approvals.json", ReplayDir: replayMount, ReplayRetentionDays: 90,
		ServerName: "example.org", Homeserver: "https://example.org"}
	ghost := "@ghost:example.org"
	master, _ := exactOldSignedKeys(t, ghost, "MATRIXGO")
	c.Profiles = []deviceConfig{{Login: "one", User: ghost, Device: "MATRIXGO", FallbackDevice: "RUST", Account: "local", ApprovedMaster: master,
		TokenFile: goStateMount + "/token", PickleFile: goStateMount + "/pickle"}}
	jsonFile(filepath.Join(p.ConfigDir, "worker.json"), c)
	user := "@human:example.org"
	trusted, signed := exactOldSignedKeys(t, user, "HUMAN")
	plan := approvalPlan{Revision: 1, Devices: []approvalSeed{{User: user, Device: "HUMAN", Master: trusted}},
		Routes: []allowedRoute{{Login: "one", Ghost: ghost, User: user, Device: "HUMAN", Direction: "incoming", Provider: "123@s.whatsapp.net",
			Room: "!room:example.org", Slot: "m.call#room"}}}
	policy, e := compileApprovalPlan(context.Background(), c, plan, func(context.Context, map[string]string) ([]byte, error) { return []byte(signed), nil })
	if e != nil {
		t.Fatal(e)
	}
	write(filepath.Join(p.ConfigDir, "approvals.json"), policy, 0600)
	originalSocket := composeMount{Type: "volume", Source: "native-worker-socket", Target: existingSocketMount}
	service := map[string]resolvedService{
		connectorName: {Mounts: []composeMount{originalSocket}, Groups: []string{gid}, Env: map[string]string{"GID": gid}},
		nativeWorkerName: {User: owner, Mounts: []composeMount{originalSocket, strictBind(p.NativeState, nativeStateMount, false)},
			Env: map[string]string{"RTC_WORKER_SOCKET": existingSocketMount + "/worker.sock", "RTC_REPLAY_RETENTION_DAYS": "90"}},
		nativeProvisionerName: {Mounts: []composeMount{strictBind(p.NativeState, nativeStateMount, false)}},
	}
	jsonFile(p.ResolvedBase, map[string]any{"services": service})
	original, e := os.ReadFile(p.ResolvedBase)
	if e != nil {
		t.Fatal(e)
	}
	const bin = "go-runtime/worker/mautrix-whatsapp-call-worker"
	elf := make([]byte, 120)
	copy(elf, []byte("\x7fELF\x02\x01\x01"))
	for offset, value := range map[int]uint16{16: 2, 18: 62, 52: 64, 54: 56, 56: 1, 58: 64} {
		binary.LittleEndian.PutUint16(elf[offset:], value)
	}
	binary.LittleEndian.PutUint32(elf[20:], 1)
	binary.LittleEndian.PutUint64(elf[32:], 64)
	binary.LittleEndian.PutUint32(elf[64:], 1)
	write(filepath.Join(p.ArtifactDir, bin), elf, 0700)
	write(filepath.Join(p.ArtifactDir, "go-runtime/worker/Dockerfile"), []byte("fixture Docker context; never built"), 0600)
	h := sha256.Sum256(elf)
	jsonFile(filepath.Join(p.ArtifactDir, "BUILD-RECORD.json"), map[string]any{"backend": "go", "channel": "shadow-only", "executables": map[string]string{bin: hex.EncodeToString(h[:])}})
	data, e := renderCutoverCompose(p)
	if e != nil {
		t.Fatal(e)
	}
	var got struct {
		Services map[string]resolvedService `json:"services"`
	}
	if json.Unmarshal(data, &got) != nil || len(got.Services) != 4 || got.Services[goWorkerName].User != owner ||
		len(got.Services[nativeWorkerName].Profiles) != 1 || got.Services[nativeWorkerName].Profiles[0] != nativeFallbackProfile ||
		len(got.Services[nativeProvisionerName].Profiles) != 1 ||
		got.Services[connectorName].Mounts[0].Source != p.RuntimeDir ||
		got.Services[connectorName].Mounts[0].Target != existingSocketMount ||
		!bytes.Contains(data, []byte(`"cutover-ready"`)) || got.Services[connectorName].Depends[goWorkerName] == nil {
		t.Fatal("overlay dropped readiness or rollback isolation")
	}
	shared, ok := mountAt(got.Services[goWorkerName], replayMount)
	if !ok || shared.Source != filepath.Join(p.NativeState, "seen-calls") || shared.ReadOnly {
		t.Fatal("candidate did not preserve replay inode and writer ownership")
	}
	after, e := os.ReadFile(p.ResolvedBase)
	if e != nil || !bytes.Equal(after, original) {
		t.Fatal("renderer modified fallback definition")
	}
	planFile := filepath.Join(base, "cutover-plan.json")
	jsonFile(planFile, p)
	if e = prepareCutoverCompose(planFile); e != nil {
		t.Fatal(e)
	}
	if e = prepareCutoverCompose(planFile); e == nil {
		t.Fatal("replaced overlay without approval")
	}
	if compose := os.Getenv("MATRIXRTC_TEST_COMPOSE"); compose != "" {
		verifyDockerComposeResolution(t, compose, service, base, p)
	}
	for _, fail := range []bool{false, true} {
		verifyCutoverDriver(t, base, p, planFile, original, hex.EncodeToString(h[:]), fail)
	}
	if e = os.Remove(p.Output); e != nil {
		t.Fatal(e)
	}
	fail := func(name string) {
		t.Helper()
		if _, e := renderCutoverCompose(p); e == nil {
			t.Fatalf("refused to reject %s", name)
		}
	}
	p.ConnectorUID++
	fail("wrong connector UID")
	p.ConnectorUID--
	legacy := service[nativeWorkerName]
	legacy.Env["RTC_REPLAY_RETENTION_DAYS"] = "89"
	jsonFile(p.ResolvedBase, map[string]any{"services": service})
	fail("different replay horizon")
	write(p.ResolvedBase, original, 0600)
	write(filepath.Join(p.RuntimeDir, "worker.sock"), []byte("unrecognized file"), 0600)
	fail("occupied replacement socket")
	if e = os.Remove(filepath.Join(p.RuntimeDir, "worker.sock")); e != nil {
		t.Fatal(e)
	}
	elf[119] = 1
	write(filepath.Join(p.ArtifactDir, bin), elf, 0700)
	fail("altered binary")
	elf[119] = 0
	write(filepath.Join(p.ArtifactDir, bin), elf, 0700)
	legacy.Env["RTC_REPLAY_RETENTION_DAYS"] = "90"

	dataDir := filepath.Join(base, "original-data")
	for _, path := range []string{dataDir, filepath.Join(p.ArtifactDir, "bridge"), filepath.Join(p.ConfigDir, "connector-staging")} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(p.ArtifactDir, connectorArtifact), elf, 0700)
	sha := hex.EncodeToString(h[:])
	artifact := map[string]any{"backend": "go", "channel": "go-only", "schema": 2,
		"source_revision": strings.Repeat("a", 40), "bridge_base_revision": strings.Repeat("b", 40),
		"executables": map[string]string{bin: sha, connectorArtifact: sha}}
	jsonFile(filepath.Join(p.ArtifactDir, "BUILD-RECORD.json"), artifact)
	detachedBase := resolvedService{Mounts: []composeMount{strictBind(dataDir, "/data", false)}}
	service[connectorName] = detachedBase
	jsonFile(p.ResolvedBase, map[string]any{"services": service})
	fail("unreviewed detached connector")
	detached := detachedConnector{Project: "rtcfixture", ImageID: "sha256:" + strings.Repeat("1", 64), DataDirectory: dataDir, BinarySHA: sha, GID: 1000}
	receipt := filepath.Join(p.ConfigDir, "connector-staging", "stage-receipt.json")
	jsonFile(receipt, detached)
	p.Detached = &detached
	out, e := renderCutoverCompose(p)
	if e != nil {
		t.Fatal("approved detached connector was rejected", e)
	}
	var rendered struct {
		Services map[string]struct {
			resolvedService
			Image   string   `json:"image"`
			Command []string `json:"command"`
		} `json:"services"`
	}
	if json.Unmarshal(out, &rendered) != nil {
		t.Fatal("could not read detached overlay")
	}
	replacement := rendered.Services[connectorName]
	mount, ok := mountAt(replacement.resolvedService, connectorTarget)
	sock, sockOK := mountAt(replacement.resolvedService, existingSocketMount)
	if !ok || !mount.ReadOnly || mount.Source != filepath.Join(p.ArtifactDir, connectorArtifact) || !sockOK || sock.Source != p.RuntimeDir ||
		replacement.Image != rollbackImageTag(detached.Project, detached.ImageID) || replacement.User != strconv.Itoa(int(p.ConnectorUID))+":1000" ||
		!slices.Equal(replacement.Command, []string{"-c", "/data/config.yaml"}) {
		t.Fatal("detached upgrade did not preserve engine and principal while wiring Go")
	}
	if !noMountTarget(replacement.resolvedService, "/data") {
		t.Fatal("detached overlay replaced the connector data bind")
	}
	if compose := os.Getenv("MATRIXRTC_TEST_COMPOSE"); compose != "" {
		verifyDetachedComposeResolution(t, compose, service, p, out)
	}
	wrong := detached
	wrong.GID++
	jsonFile(receipt, wrong)
	fail("changed detached receipt")
	jsonFile(receipt, detached)
	elf[119] = 1
	write(filepath.Join(p.ArtifactDir, connectorArtifact), elf, 0700)
	fail("changed detached connector binary")
	write(filepath.Join(p.ArtifactDir, connectorArtifact), elf[:len(elf)-1], 0700)
	fail("truncated detached connector binary")
}

func verifyDetachedComposeResolution(t *testing.T, compose string, service map[string]resolvedService, p composeCutoverPlan, overlay []byte) {
	t.Helper()
	root := t.TempDir()
	services := map[string]any{}
	for name, fixture := range service {
		raw, e := json.Marshal(fixture)
		if e != nil {
			t.Fatal(e)
		}
		var model map[string]any
		if json.Unmarshal(raw, &model) != nil {
			t.Fatal("invalid fixture")
		}
		for k, value := range model {
			if value == nil || value == "" {
				delete(model, k)
			}
		}
		model["image"] = "fixture-registry.invalid/" + name + ":test"
		services[name] = model
	}
	manifest, e := json.Marshal(map[string]any{"services": services, "volumes": map[string]any{"native-worker-socket": struct{}{}}})
	if e != nil {
		t.Fatal(e)
	}
	origin := filepath.Join(root, "original.json")
	override := filepath.Join(root, "go.json")
	if os.WriteFile(origin, manifest, 0600) != nil || os.WriteFile(override, overlay, 0600) != nil {
		t.Fatal("cannot write detached Compose fixture")
	}
	args := []string{"--project-directory", root, "-p", p.Detached.Project, "-f", origin}
	resolve := func(extra ...string) map[string]resolvedService {
		params := append(append(slices.Clone(args), extra...), "config", "--format", "json")
		cmd := exec.Command(compose, params...)
		cmd.Env = append(os.Environ(), "COMPOSE_PROFILES=", "COMPOSE_ENV_FILES=")
		raw, e := cmd.Output()
		if e != nil {
			if exit, ok := e.(*exec.ExitError); ok {
				t.Fatalf("detached Compose model: %s", exit.Stderr)
			}
			t.Fatal(e)
		}
		var out struct {
			Services map[string]resolvedService `json:"services"`
		}
		if json.Unmarshal(raw, &out) != nil {
			t.Fatal("bad Compose output")
		}
		return out.Services
	}
	old := resolve()
	next := resolve("-f", override)
	newData, ok := mountAt(next[connectorName], "/data")
	newSocket, sock := mountAt(next[connectorName], existingSocketMount)
	if !ok || newData.Source != p.Detached.DataDirectory || newData.ReadOnly || !sock || newSocket.Type != "bind" || newSocket.Source != p.RuntimeDir ||
		!noMountTarget(old[connectorName], existingSocketMount) {
		t.Fatal("real Compose model lost original data or selected the wrong socket")
	}
	if _, active := next[nativeWorkerName]; active {
		t.Fatal("real Compose model activated both workers")
	}
	t.Log("Docker Compose resolved detached replacement with original data and isolated Go socket")
}

func verifyDockerComposeResolution(t *testing.T, compose string, service map[string]resolvedService, base string, p composeCutoverPlan) {
	t.Helper()
	services := map[string]map[string]any{}
	for name, fixture := range service {
		raw, e := json.Marshal(fixture)
		if e != nil {
			t.Fatal(e)
		}
		var doc map[string]any
		if json.Unmarshal(raw, &doc) != nil {
			t.Fatal("prepare Compose fixture")
		}
		doc["image"] = "fixture-registry.invalid/" + name + ":test"
		for k, v := range doc {
			if v == nil || v == "" {
				delete(doc, k)
			}
		}
		services[name] = doc
	}
	manifest, e := json.Marshal(map[string]any{"services": services, "volumes": map[string]any{"native-worker-socket": struct{}{}}})
	if e != nil {
		t.Fatal(e)
	}
	source := filepath.Join(base, "compose-base.json")
	if e = os.WriteFile(source, manifest, 0600); e != nil {
		t.Fatal(e)
	}
	baseArgs := []string{"--project-directory", base, "-p", "rtcfixture", "-f", source}
	resolve := func(extra ...string) map[string]resolvedService {
		t.Helper()
		args := append(append([]string{}, baseArgs...), extra...)
		args = append(args, "config", "--format", "json")
		run := exec.Command(compose, args...)
		run.Env = append(os.Environ(), "COMPOSE_PROFILES=", "COMPOSE_ENV_FILES=")
		data, e := run.Output()
		if e != nil {
			if exit, ok := e.(*exec.ExitError); ok {
				t.Fatalf("Docker Compose config rejected the fixture: %s", exit.Stderr)
			}
			t.Fatal(e)
		}
		var model struct{ Services map[string]resolvedService }
		if json.Unmarshal(data, &model) != nil {
			t.Fatal("invalid Compose JSON model")
		}
		return model.Services
	}
	cutover := resolve("-f", p.Output)
	cm, ok := mountAt(cutover[connectorName], existingSocketMount)
	if !ok || cm.Type != "bind" || cm.Source != p.RuntimeDir || cutover[connectorName].Depends[goWorkerName] == nil {
		t.Fatal("Docker Compose did not replace the existing mount at the same target")
	}
	for _, name := range []string{nativeWorkerName, nativeProvisionerName} {
		if _, active := cutover[name]; active {
			t.Fatalf("fallback service still active by default: %s", name)
		}
	}
	fallback := resolve()
	restore, ok := mountAt(fallback[connectorName], existingSocketMount)
	if !ok || restore.Type != "volume" || restore.Source != "native-worker-socket" || fallback[connectorName].Depends[goWorkerName] != nil {
		t.Fatal("removing the generated overlay did not restore the native route")
	}
	t.Log("Docker Compose resolved cutover bind and independent native rollback")
}

func verifyCutoverDriver(t *testing.T, base string, p composeCutoverPlan, overlayPlan string, original []byte, hash string, simulateFailure bool) {
	t.Helper()
	ctx := context.Background()
	dp := dockerCutoverPlan{Project: "rtcfixture", ProjectDir: base, BaseFiles: []string{p.ResolvedBase}, OverlayPlan: overlayPlan, ConfirmMaintenance: true}
	planPath := filepath.Join(base, "operations.json")
	raw, e := json.Marshal(dp)
	if e != nil || os.WriteFile(planPath, raw, 0600) != nil {
		t.Fatal("could not set up maintenance fixture")
	}
	running := map[string]bool{connectorName: true, nativeProvisionerName: true, nativeWorkerName: true}
	connectorGo := false
	mutations := 0
	legacyContainer := map[string]string{}
	imageNames := map[string]string{}
	knownImages := map[string]string{}
	for i, service := range legacyServices {
		container := strings.Repeat(string(rune('a'+i)), 64)
		id := "sha256:" + strings.Repeat(string(rune('1'+i)), 64)
		legacyContainer[service], knownImages[container], imageNames[id] = container, id, id
	}
	runner := func(_ context.Context, args []string) ([]byte, error) {
		if len(args) < 2 {
			t.Fatal("truncated invocation")
		}
		if args[0] == "container" {
			if id := knownImages[args[len(args)-1]]; id != "" && args[1] == "inspect" {
				return []byte(id + "\n"), nil
			}
			t.Fatal("queried an unknown legacy container")
		}
		if args[0] == "image" {
			switch args[1] {
			case "inspect":
				last := args[len(args)-1]
				if last == goWorkerName+":sha256-"+hash {
					return []byte(hash + "\n"), nil
				}
				if id := imageNames[last]; id != "" {
					return []byte(id + "\n"), nil
				}
				return nil, errors.New("no such image")
			case "tag":
				if id := imageNames[args[2]]; id != "" && args[3] == rollbackImageTag(dp.Project, id) {
					imageNames[args[3]] = id
					return nil, nil
				}
				t.Fatal("tag did not pin the known legacy image")
			}
			t.Fatal("unexpected image operation")
		}
		goMode := slices.Contains(args, p.Output)
		var action string
		for _, arg := range args {
			switch arg {
			case "config", "ps", "stop", "up", "exec":
				action = arg
			}
			if action != "" {
				break
			}
		}
		switch action {
		case "config":
			if goMode {
				t.Fatal("unexpected active model request")
			}
			return append([]byte(nil), original...), nil
		case "ps":
			if service := args[len(args)-1]; running[service] {
				if id := legacyContainer[service]; id != "" {
					return []byte(id + "\n"), nil
				}
				return []byte(strings.Repeat("f", 64) + "\n"), nil
			}
			return nil, nil
		case "stop":
			mutations++
			running[args[len(args)-1]] = false
			return nil, nil
		case "up":
			mutations++
			if !slices.Contains(args, "--no-build") || !slices.Contains(args, "--pull") || !slices.Contains(args, "never") {
				t.Fatal("would build or pull an image during cutover")
			}
			if !goMode && !slices.Contains(args, filepath.Join(p.ConfigDir, "native-rollback-images.json")) {
				t.Fatal("native rollback did not select the pinned image overlay")
			}
			last := args[len(args)-1]
			if last == goWorkerName {
				if running[connectorName] || running[nativeWorkerName] || running[nativeProvisionerName] {
					t.Fatal("would start Go without draining old services")
				}
				if !goMode || !slices.Contains(args, "never") {
					t.Fatal("wrong Go build policy")
				}
			}
			if last == connectorName {
				connectorGo = goMode
			}
			if slices.Contains(args, nativeWorkerName) && slices.Contains(args, nativeProvisionerName) {
				if running[goWorkerName] {
					t.Fatal("would restore native against a running Go worker")
				}
				running[nativeWorkerName] = true
			}
			running[last] = true
			return nil, nil
		case "exec":
			if slices.Contains(args, effectiveConnectorUID) {
				return []byte(strconv.Itoa(int(p.ConnectorUID)) + "\n"), nil
			}
			if slices.Contains(args, verifyConnectorSocket) && goMode && simulateFailure {
				return nil, errors.New("synthetic permission error during cutover")
			}
			return nil, nil
		default:
			t.Fatalf("unexpected Docker operation %v", args)
		}
		return nil, nil
	}
	driver, e := readDockerCutoverDriver(planPath, runner)
	if e != nil {
		t.Fatal(e)
	}
	e = performGoCutover(ctx, driver)
	if simulateFailure {
		if !errors.Is(e, errCutoverRecovered) {
			t.Fatalf("unexpected failed switch status: %v", e)
		}
	} else {
		if e != nil || !connectorGo || !running[goWorkerName] || running[nativeWorkerName] {
			t.Fatalf("wrong Go switch outcome: %v", e)
		}
		if e = driver.rollback(ctx); e != nil {
			t.Fatalf("manual rollback: %v", e)
		}
	}
	if connectorGo || !running[connectorName] || running[goWorkerName] ||
		!running[nativeWorkerName] || !running[nativeProvisionerName] {
		t.Fatal("native rollback incomplete")
	}
	before := mutations
	if e = performGoCutover(ctx, driver); !errors.Is(e, errCutoverPreflight) || mutations != before {
		t.Fatal("durable journal did not block repeat switch")
	}
	for _, candidate := range []string{driver.journal, driver.journal + ".activated", driver.journal + ".restored"} {
		if e = os.Remove(candidate); e != nil && !os.IsNotExist(e) {
			t.Fatal(e)
		}
	}
}

func TestGoCutoverLockIsExclusiveAndReusable(t *testing.T) {
	folder := filepath.Join(t.TempDir(), "config")
	if e := os.Mkdir(folder, 0700); e != nil {
		t.Fatal(e)
	}
	p := filepath.Join(folder, "lock")
	a, e := openSwitchLock(p)
	if e != nil {
		t.Fatal(e)
	}
	if b, e := openSwitchLock(p); e == nil {
		b.Close()
		t.Fatal("second cutover acquired the same lock")
	}
	a.Close()
	b, e := openSwitchLock(p)
	if e != nil {
		t.Fatal(e)
	}
	b.Close()
}

func TestProvisioningOverlayKeepsNativeCredentialsOutOfCallServices(t *testing.T) {
	root := t.TempDir()
	p := composeCutoverPlan{
		ResolvedBase: filepath.Join(root, "compose-base.json"), RuntimeDir: filepath.Join(root, "run"), NativeState: filepath.Join(root, "native"),
		GoState: filepath.Join(root, "go-state"), ConfigDir: filepath.Join(root, "go-config"), ArtifactDir: filepath.Join(root, "artifact"),
		ConnectorUID: uint32(os.Geteuid() + 222),
	}
	p.Output = filepath.Join(p.ConfigDir, "go-preparation.json")
	for _, dir := range []string{p.NativeState, p.GoState, p.ConfigDir, filepath.Join(p.ArtifactDir, "go-runtime", "worker"), filepath.Join(p.NativeState, "seen-calls")} {
		if e := os.MkdirAll(dir, 0700); e != nil {
			t.Fatal(e)
		}
	}
	if e := os.Mkdir(p.RuntimeDir, 0710); e != nil {
		t.Fatal(e)
	}
	write := func(path string, data []byte, mode os.FileMode) {
		t.Helper()
		if e := os.WriteFile(path, data, mode); e != nil {
			t.Fatal(e)
		}
	}
	jsonFile := func(path string, v any) {
		t.Helper()
		raw, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		write(path, raw, 0600)
	}
	const exe = "go-runtime/worker/mautrix-whatsapp-call-worker"
	elf := make([]byte, 120)
	copy(elf, []byte("\x7fELF\x02\x01\x01"))
	for offset, value := range map[int]uint16{16: 2, 18: 62, 52: 64, 54: 56, 56: 1, 58: 64} {
		binary.LittleEndian.PutUint16(elf[offset:], value)
	}
	binary.LittleEndian.PutUint32(elf[20:], 1)
	binary.LittleEndian.PutUint64(elf[32:], 64)
	binary.LittleEndian.PutUint32(elf[64:], 1)
	write(filepath.Join(p.ArtifactDir, exe), elf, 0700)
	write(filepath.Join(p.ArtifactDir, "go-runtime/worker/Dockerfile"), []byte("only a fixture image outline"), 0600)
	sum := sha256.Sum256(elf)
	jsonFile(filepath.Join(p.ArtifactDir, "BUILD-RECORD.json"), map[string]any{
		"backend": "go", "channel": "shadow-only", "executables": map[string]string{exe: hex.EncodeToString(sum[:])},
	})
	reg := filepath.Join(root, "original-registration.yaml")
	write(reg, []byte("synthetic registration (renderer does not read its contents)"), 0600)
	socketGroup := fixtureSocketGroup(t, p.RuntimeDir)
	gid := strconv.Itoa(socketGroup)
	owner := strconv.Itoa(os.Geteuid()) + ":" + gid
	service := map[string]any{
		connectorName: map[string]any{"image": "fixture-registry.invalid/old-connector:test", "group_add": []string{gid}, "environment": map[string]string{"GID": gid}, "volumes": []composeMount{{Type: "volume", Source: "legacy", Target: existingSocketMount}}},
		nativeWorkerName: map[string]any{"image": "fixture-registry.invalid/native:test", "user": owner,
			"environment": map[string]string{"RTC_WORKER_SOCKET": existingSocketMount + "/worker.sock", "RTC_REPLAY_RETENTION_DAYS": "101"},
			"volumes":     []composeMount{strictBind(p.NativeState, nativeStateMount, false)}},
		nativeProvisionerName: map[string]any{"image": "fixture-registry.invalid/native:test", "volumes": []composeMount{strictBind(reg, prepRegistrationMount, true)}},
	}
	jsonFile(p.ResolvedBase, map[string]any{"services": service, "volumes": map[string]any{"legacy": struct{}{}}})
	raw, e := renderPreparationCompose(p)
	if e != nil {
		t.Fatal(e)
	}
	var parsed struct{ Services map[string]resolvedService }
	if json.Unmarshal(raw, &parsed) != nil || len(parsed.Services) != 1 {
		t.Fatal("provisioning overlay replaced existing services")
	}
	prep := parsed.Services[goPreparationName]
	native, ok := mountAt(prep, nativeReadOnlyMount)
	registration, rok := mountAt(prep, prepRegistrationMount)
	replay, rpok := mountAt(prep, replayMount)
	if !ok || !rok || !rpok || !native.ReadOnly || !registration.ReadOnly || !replay.ReadOnly || native.Source != p.NativeState || registration.Source != reg ||
		prep.Env["RTC_EXPECTED_REPLAY_RETENTION"] != "101" || len(prep.Profiles) != 1 || prep.Profiles[0] != goPreparationProfile {
		t.Fatal("preparation modified native recovery inputs or ran by default")
	}
	write(p.Output, raw, 0600)
	if compose := os.Getenv("MATRIXRTC_TEST_COMPOSE"); compose != "" {
		resolve := func(extra ...string) map[string]resolvedService {
			t.Helper()
			args := []string{"--project-directory", root, "-p", "rtcprep", "-f", p.ResolvedBase, "-f", p.Output}
			args = append(args, extra...)
			args = append(args, "config", "--format", "json")
			cmd := exec.Command(compose, args...)
			cmd.Env = append(os.Environ(), "COMPOSE_PROFILES=")
			parsed, e := cmd.Output()
			if e != nil {
				if exit, ok := e.(*exec.ExitError); ok {
					t.Fatalf("Docker Compose rejected preparation: %s", exit.Stderr)
				}
				t.Fatal(e)
			}
			var model struct{ Services map[string]resolvedService }
			if json.Unmarshal(parsed, &model) != nil {
				t.Fatal("invalid model")
			}
			return model.Services
		}
		current := resolve()
		if _, active := current[goPreparationName]; active {
			t.Fatal("preparation starts on normal compose up")
		}
		modeled := resolve("--profile", goPreparationProfile)
		deferConnect, ok := mountAt(modeled[connectorName], existingSocketMount)
		roBind, confirmed := mountAt(modeled[goPreparationName], prepRegistrationMount)
		if !ok || deferConnect.Type != "volume" || deferConnect.Source != "legacy" || !confirmed || !roBind.ReadOnly {
			t.Fatal("preparation changed the installed connector route")
		}
	}
	if e = os.Remove(p.Output); e != nil {
		t.Fatal(e)
	}
	service[nativeProvisionerName] = map[string]any{"image": "fixture-registry.invalid/native:test",
		"volumes": []composeMount{strictBind(reg, prepRegistrationMount, false)}}
	jsonFile(p.ResolvedBase, map[string]any{"services": service})
	if _, e = renderPreparationCompose(p); e == nil {
		t.Fatal("accepted a writable legacy credential mount")
	}

	dataDir := filepath.Join(root, "original-bridge-data")
	if e = os.Mkdir(dataDir, 0700); e != nil {
		t.Fatal(e)
	}
	confPath := filepath.Join(dataDir, "config.yaml")
	passPath := filepath.Join(root, "legacy-passphrase")
	write(confPath, []byte("private synthetic bridge config"), 0600)
	write(passPath, []byte("private synthetic store passphrase"), 0600)
	originalConnector := service[connectorName].(map[string]any)
	originalConnector["volumes"] = append(originalConnector["volumes"].([]composeMount), strictBind(dataDir, "/data", false))
	originalWorker := service[nativeWorkerName].(map[string]any)
	originalWorker["volumes"] = append(originalWorker["volumes"].([]composeMount), strictBind(passPath, legacyPassMount, true))
	service[nativeProvisionerName] = map[string]any{"volumes": []composeMount{strictBind(reg, prepRegistrationMount, true),
		strictBind(passPath, legacyPassMount, true), strictBind(confPath, legacyConfigMount, true)}}
	jsonFile(p.ResolvedBase, map[string]any{"services": service})
	p.LegacyTrust = true
	raw, e = renderPreparationCompose(p)
	if e != nil || json.Unmarshal(raw, &parsed) != nil || len(parsed.Services) != 1 {
		t.Fatal("selective legacy preparation overlay rejected", e)
	}
	for _, entry := range [][2]string{{legacyPassMount, passPath}, {legacyConfigMount, confPath}, {legacyDataMount, dataDir}} {
		m, ok := mountAt(parsed.Services[goPreparationName], entry[0])
		if !ok || !m.ReadOnly || m.Source != entry[1] {
			t.Fatal("legacy import lacks least-privilege prep mount", entry[0])
		}
	}
	if bytes.Contains(raw, []byte("private synthetic")) {
		t.Fatal("legacy credentials leaked into render")
	}
	p.LegacyTrust = false
	raw, e = renderPreparationCompose(p)
	if e != nil || bytes.Contains(raw, []byte(legacyPassMount)) {
		t.Fatal("ordinary prep opted into legacy secret reads", e)
	}
}
