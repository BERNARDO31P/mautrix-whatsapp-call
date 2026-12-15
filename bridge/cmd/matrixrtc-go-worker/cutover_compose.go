//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"golang.org/x/sys/unix"
)

const (
	goWorkerName          = "mautrix-whatsapp-call-go-worker"
	nativeWorkerName      = "mautrix-whatsapp-call-worker"
	nativeProvisionerName = "mautrix-whatsapp-call-provisioner"
	connectorName         = "mautrix-whatsapp"
	existingSocketMount   = "/run/mautrix-whatsapp-call"
	goSocketMount         = "/run/mautrix-whatsapp-call-go"
	goStateMount          = "/var/lib/mautrix-whatsapp-call-go"
	nativeStateMount      = "/var/lib/mautrix-whatsapp-call"
	replayMount           = "/var/lib/matrixrtc-replay/seen-calls"
	goConfigMount         = "/run/matrixrtc-go/config"
	nativeFallbackProfile = "matrixrtc-native-fallback"
)

type composeCutoverPlan struct {
	ResolvedBase string             `json:"resolved_base_compose_file"`
	RuntimeDir   string             `json:"go_runtime_host_dir"`
	NativeState  string             `json:"native_state_host_dir"`
	GoState      string             `json:"go_state_host_dir"`
	ConfigDir    string             `json:"go_config_host_dir"`
	ArtifactDir  string             `json:"verified_go_artifact_dir"`
	Output       string             `json:"new_overlay_file"`
	ConnectorUID uint32             `json:"observed_connector_uid"`
	Detached     *detachedConnector `json:"detached_connector,omitempty"`
	LegacyTrust  bool               `json:"import_legacy_trust,omitempty"`
}

type composeMount struct {
	Type     string `json:"type"`
	Source   string `json:"source"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"read_only,omitempty"`
	Bind     *struct {
		CreateHostPath bool `json:"create_host_path"`
	} `json:"bind,omitempty"`
}

func strictBind(src, dst string, readOnly bool) composeMount {
	return composeMount{Type: "bind", Source: src, Target: dst, ReadOnly: readOnly,
		Bind: &struct {
			CreateHostPath bool `json:"create_host_path"`
		}{}}
}

type resolvedService struct {
	User     string                     `json:"user"`
	Mounts   []composeMount             `json:"volumes"`
	Groups   []string                   `json:"group_add"`
	Env      map[string]string          `json:"environment"`
	Depends  map[string]json.RawMessage `json:"depends_on"`
	Profiles []string                   `json:"profiles"`
}

func composeSafePath(p string) bool {
	return filepath.IsAbs(p) && filepath.Clean(p) == p && !strings.ContainsAny(p, "$\x00\r\n")
}

func mountAt(s resolvedService, target string) (composeMount, bool) {
	var found composeMount
	for _, m := range s.Mounts {
		if m.Target != target {
			continue
		}
		if found.Target != "" {
			return composeMount{}, false
		}
		found = m
	}
	return found, found.Target != ""
}

func ownerDir(p string, owner uint32, mode uint32) bool {
	real, e := filepath.EvalSymlinks(p)
	var st unix.Stat_t
	return e == nil && real == p && unix.Lstat(p, &st) == nil && st.Uid == owner &&
		st.Mode&unix.S_IFMT == unix.S_IFDIR && st.Mode&0777 == mode
}

func canonicalNumber(s string) (uint32, bool) {
	v, e := strconv.ParseUint(s, 10, 32)
	return uint32(v), e == nil && uint32(v) != ^uint32(0) && strconv.FormatUint(v, 10) == s
}

func matchWorkerArtifact(p string) (string, error) {
	const binary = "go-runtime/worker/mautrix-whatsapp-call-worker"
	recordPath := filepath.Join(p, "BUILD-RECORD.json")
	if privateSafePath(recordPath, false) != nil {
		return "", errConfig
	}
	m, e := os.Open(recordPath)
	if e != nil {
		return "", errConfig
	}
	defer m.Close()
	record, e := io.ReadAll(io.LimitReader(m, (12<<10)+1))
	if e != nil || len(record) > 12<<10 {
		return "", errConfig
	}
	var metadata struct {
		Backend        string            `json:"backend"`
		Channel        string            `json:"channel"`
		Schema         int               `json:"schema"`
		SourceRevision string            `json:"source_revision"`
		Executables    map[string]string `json:"executables"`
	}
	if strictjson.Decode(record, &metadata, false) != nil || metadata.Backend != "go" || len(metadata.Executables[binary]) != 64 ||
		(metadata.Channel != "shadow-only" && metadata.Channel != "go-only") {
		return "", errConfig
	}
	if metadata.Channel == "go-only" {
		rev := metadata.SourceRevision
		decoded, e := hex.DecodeString(rev)
		if metadata.Schema != 2 || e != nil || (len(decoded) != 20 && len(decoded) != 32) || hex.EncodeToString(decoded) != rev {
			return "", errConfig
		}
	} else if metadata.Schema > 1 || metadata.SourceRevision != "" {
		return "", errConfig
	}
	if privateSafePath(filepath.Join(p, binary), true) != nil || privateSafePath(filepath.Join(p, "go-runtime/worker/Dockerfile"), false) != nil {
		return "", errConfig
	}
	f, e := os.Open(filepath.Join(p, binary))
	if e != nil {
		return "", errConfig
	}
	defer f.Close()
	header, e := elf.NewFile(f)
	if e != nil || header.Class != elf.ELFCLASS64 || header.Data != elf.ELFDATA2LSB ||
		header.Machine != elf.EM_X86_64 || header.Type != elf.ET_EXEC || len(header.Progs) == 0 {
		return "", errConfig
	}
	for _, prog := range header.Progs {
		if prog.Type == elf.PT_INTERP {
			return "", errConfig
		}
	}
	h := sha256.New()
	const limit = 96 << 20
	n, e := io.Copy(h, io.LimitReader(f, limit+1))
	if e != nil || n <= 0 || n > limit || hex.EncodeToString(h.Sum(nil)) != metadata.Executables[binary] {
		return "", errConfig
	}
	return metadata.Executables[binary], nil
}

func privateSafePath(p string, executable bool) error {
	real, e := filepath.EvalSymlinks(p)
	if e != nil || real != p {
		return errConfig
	}
	st, e := os.Lstat(p)
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0022 != 0 ||
		(executable && st.Mode().Perm()&0100 == 0) {
		return errConfig
	}
	return nil
}

// renderCutoverCompose prepares data only; it does not invoke Docker,
// restart a service, change credentials or touch the rollback configuration.
func renderCutoverCompose(p composeCutoverPlan) ([]byte, error) {
	return cutoverComposeDocument(p, true)
}

func cutoverComposeDocument(p composeCutoverPlan, requireNew bool) ([]byte, error) {
	for _, a := range []string{p.ResolvedBase, p.RuntimeDir, p.NativeState, p.GoState, p.ConfigDir, p.ArtifactDir, p.Output} {
		if !composeSafePath(a) {
			return nil, errConfig
		}
	}
	if p.ConnectorUID == 0 || p.ConnectorUID == ^uint32(0) || filepath.Dir(p.Output) != p.ConfigDir ||
		p.Output == p.ResolvedBase || (requireNew && !absentFile(p.Output)) || privateDir(p.ConfigDir, false) != nil {
		return nil, errConfig
	}
	exact := []string{p.NativeState, p.GoState, p.ConfigDir, p.RuntimeDir, p.ArtifactDir}
	for i, p1 := range exact {
		for _, p2 := range exact[i+1:] {
			if p1 == p2 || within(p1, p2) || within(p2, p1) || sameDirectory(p1, p2) {
				return nil, errConfig
			}
		}
	}
	confFile := filepath.Join(p.ConfigDir, "worker.json")
	c, e := loadConfig(confFile)
	if e != nil || !c.EnableCalls || c.SocketPolicy == nil || c.StateDir != goStateMount ||
		c.Socket != goSocketMount+"/worker.sock" || c.ReplayDir != replayMount || c.ReplayRetentionDays == 0 ||
		c.SocketPolicy.BridgeUID != p.ConnectorUID || c.ApprovalFile != goConfigMount+"/approvals.json" {
		return nil, errConfig
	}
	approval, e := readPolicy(filepath.Join(p.ConfigDir, "approvals.json"))
	if e != nil || verifyCutoverCoverage(c, approval) != nil {
		return nil, errConfig
	}
	artifactSHA, e := matchWorkerArtifact(p.ArtifactDir)
	if e != nil {
		return nil, e
	}
	raw, e := readPrivateFile(p.ResolvedBase, 2<<20)
	if e != nil {
		return nil, e
	}
	defer clear(raw)
	var model struct {
		Services map[string]resolvedService `json:"services"`
	}
	if strictjson.Decode(raw, &model, false) != nil || model.Services == nil {
		return nil, errConfig
	}
	legacy, ok1 := model.Services[nativeWorkerName]
	provisioner, ok2 := model.Services[nativeProvisionerName]
	connector, ok3 := model.Services[connectorName]
	_, goAlready := model.Services[goWorkerName]
	if !ok1 || !ok2 || !ok3 || goAlready || len(legacy.Profiles) != 0 || len(provisioner.Profiles) != 0 {
		return nil, errConfig
	}
	u, g, valid := strings.Cut(legacy.User, ":")
	nativeUID, uok := canonicalNumber(u)
	nativeGID, gok := canonicalNumber(g)
	if !valid || !uok || !gok || nativeGID != c.SocketPolicy.GroupID || nativeUID == c.SocketPolicy.BridgeUID {
		return nil, errConfig
	}
	gid := strconv.FormatUint(uint64(nativeGID), 10)
	hasGroup := false
	for _, entry := range connector.Groups {
		hasGroup = hasGroup || entry == gid
	}
	replayDays, rvalid := canonicalNumber(legacy.Env["RTC_REPLAY_RETENTION_DAYS"])
	nativeMount, nok := mountAt(legacy, nativeStateMount)
	provisionMount, pok := mountAt(provisioner, nativeStateMount)
	originalSocket, sok := mountAt(connector, existingSocketMount)
	legacySocket, lok := mountAt(legacy, existingSocketMount)
	if !rvalid || replayDays != uint32(c.ReplayRetentionDays) ||
		!nok || nativeMount.Type != "bind" || nativeMount.ReadOnly || nativeMount.Source != p.NativeState ||
		!pok || provisionMount.Type != "bind" || provisionMount.Source != p.NativeState ||
		!lok || legacySocket.Type != "volume" || legacySocket.Source == "" ||
		legacy.Env["RTC_WORKER_SOCKET"] != existingSocketMount+"/worker.sock" {
		return nil, errConfig
	}
	connectorChanges := map[string]any{
		"volumes":    []composeMount{strictBind(p.RuntimeDir, existingSocketMount, false)},
		"depends_on": map[string]any{goWorkerName: map[string]string{"condition": "service_healthy"}},
	}
	if p.Detached == nil {
		if !hasGroup || connector.Env["GID"] != gid || !sok || originalSocket.Type != "volume" ||
			originalSocket.Source != legacySocket.Source {
			return nil, errConfig
		}
	} else {
		connectorChanges, e = detachedConnectorDocument(p, connector, nativeGID)
		if e != nil {
			return nil, e
		}
	}
	if _, stale := connector.Depends[nativeWorkerName]; stale {
		return nil, errConfig
	}
	if _, stale := connector.Depends[nativeProvisionerName]; stale {
		return nil, errConfig
	}
	hostReplay := filepath.Join(p.NativeState, "seen-calls")
	hostSock := filepath.Join(p.RuntimeDir, "worker.sock")
	var rt unix.Stat_t
	real, e := filepath.EvalSymlinks(p.RuntimeDir)
	if e != nil || real != p.RuntimeDir || unix.Lstat(p.RuntimeDir, &rt) != nil || rt.Uid != nativeUID ||
		rt.Gid != nativeGID || rt.Mode&unix.S_IFMT != unix.S_IFDIR || (rt.Mode&0777 != 0710 && rt.Mode&0777 != 0750) ||
		!absentFile(hostSock) || !ownerDir(hostReplay, nativeUID, 0700) || !ownerDir(p.GoState, nativeUID, 0700) ||
		!ownerDir(p.ConfigDir, nativeUID, 0700) || !ownerDir(p.NativeState, nativeUID, 0700) {
		return nil, errConfig
	}
	graph := map[string]any{
		"services": map[string]any{
			connectorName:         connectorChanges,
			nativeWorkerName:      map[string]any{"profiles": []string{nativeFallbackProfile}},
			nativeProvisionerName: map[string]any{"profiles": []string{nativeFallbackProfile}},
			goWorkerName: map[string]any{
				"image": goWorkerName + ":sha256-" + artifactSHA,
				"build": map[string]any{"context": filepath.Join(p.ArtifactDir, "go-runtime", "worker"), "dockerfile": "Dockerfile", "labels": map[string]string{"org.opencontainers.image.revision": artifactSHA}},
				"user":  legacy.User, "init": true, "restart": "unless-stopped",
				"command":     []string{"/usr/local/bin/mautrix-whatsapp-call-worker"},
				"environment": map[string]string{"RTC_GO_WORKER_CONFIG": goConfigMount + "/worker.json"},
				"volumes":     []composeMount{strictBind(p.ConfigDir, goConfigMount, true), strictBind(p.GoState, goStateMount, false), strictBind(p.RuntimeDir, goSocketMount, false), strictBind(hostReplay, replayMount, false)},
				"read_only":   true, "cap_drop": []string{"ALL"}, "tmpfs": []string{"/tmp:rw,nosuid,nodev,noexec,size=128m"},
				"security_opt": []string{"no-new-privileges:true"}, "stop_grace_period": "55s",
				"healthcheck": map[string]any{"test": []string{"CMD", "/usr/local/bin/mautrix-whatsapp-call-worker", "cutover-ready"},
					"interval": "10s", "timeout": "4s", "retries": 8, "start_period": "20s"},
			},
		},
	}
	return json.MarshalIndent(graph, "", "  ")
}

func prepareCutoverCompose(path string) error {
	body, e := readPrivateFile(path, 16<<10)
	if e != nil {
		return e
	}
	defer clear(body)
	var p composeCutoverPlan
	if strictjson.Decode(body, &p, true) != nil || p.Output == path {
		return errConfig
	}
	overlay, e := renderCutoverCompose(p)
	if e != nil {
		return e
	}
	return durablePrivateCreate(p.Output, append(overlay, '\n'))
}
