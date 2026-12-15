//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"golang.org/x/sys/unix"
)

const (
	goPreparationName     = "mautrix-whatsapp-call-go-prepare"
	nativeReadOnlyMount   = "/run/matrixrtc-native/worker-state"
	prepRegistrationMount = "/run/secrets/mautrix-whatsapp-registration.yaml"
	goPreparationProfile  = "matrixrtc-go-preparation"
)

// renderPreparationCompose creates an explicit, stopped-by-default operator
// service. Only this preparation service sees the native read-only state
// and the existing appservice registration. The ready runtime never gets
// either mount. No existing service is changed by this overlay.
func renderPreparationCompose(p composeCutoverPlan) ([]byte, error) {
	for _, name := range []string{p.ResolvedBase, p.RuntimeDir, p.NativeState, p.GoState, p.ConfigDir, p.ArtifactDir, p.Output} {
		if !composeSafePath(name) {
			return nil, errConfig
		}
	}
	if filepath.Dir(p.Output) != p.ConfigDir || filepath.Base(p.Output) != "go-preparation.json" ||
		!absentFile(p.Output) || privateDir(p.ConfigDir, false) != nil || p.ConnectorUID == 0 {
		return nil, errConfig
	}
	roots := []string{p.RuntimeDir, p.NativeState, p.GoState, p.ConfigDir, p.ArtifactDir}
	for i, a := range roots {
		for _, b := range roots[i+1:] {
			if a == b || within(a, b) || within(b, a) || sameDirectory(a, b) {
				return nil, errConfig
			}
		}
	}
	hash, e := matchWorkerArtifact(p.ArtifactDir)
	if e != nil {
		return nil, e
	}
	var model struct {
		Services map[string]resolvedService `json:"services"`
	}
	b, e := readPrivateFile(p.ResolvedBase, 2<<20)
	if e != nil {
		return nil, e
	}
	defer clear(b)
	if strictjson.Decode(b, &model, false) != nil {
		return nil, errConfig
	}
	native, found := model.Services[nativeWorkerName]
	provisioner, provFound := model.Services[nativeProvisionerName]
	connector, connFound := model.Services[connectorName]
	_, exists := model.Services[goPreparationName]
	if !found || !provFound || !connFound || exists || len(native.Profiles) != 0 || len(provisioner.Profiles) != 0 {
		return nil, errConfig
	}
	user, group, ok := strings.Cut(native.User, ":")
	uid, uok := canonicalNumber(user)
	gid, gok := canonicalNumber(group)
	bridgeInGroup := false
	for _, g := range connector.Groups {
		bridgeInGroup = bridgeInGroup || g == group
	}
	if !ok || !uok || !gok || gid == 0 || uid == p.ConnectorUID {
		return nil, errConfig
	}
	if p.Detached == nil {
		if !bridgeInGroup || connector.Env["GID"] != group {
			return nil, errConfig
		}
	} else if _, e := detachedConnectorDocument(p, connector, gid); e != nil {
		return nil, e
	}
	mount, nok := mountAt(native, nativeStateMount)
	source, rok := mountAt(provisioner, prepRegistrationMount)
	if !nok || mount.Type != "bind" || mount.Source != p.NativeState || mount.ReadOnly ||
		!rok || source.Type != "bind" || !source.ReadOnly || !composeSafePath(source.Source) ||
		privateSafePath(source.Source, false) != nil || native.Env["RTC_WORKER_SOCKET"] != existingSocketMount+"/worker.sock" {
		return nil, errConfig
	}
	days, dok := canonicalNumber(native.Env["RTC_REPLAY_RETENTION_DAYS"])
	hostReplay := filepath.Join(p.NativeState, "seen-calls")
	if !dok || days < 1 || days > 3650 || !ownerDir(hostReplay, uid, 0700) ||
		!ownerDir(p.NativeState, uid, 0700) || !ownerDir(p.GoState, uid, 0700) || !ownerDir(p.ConfigDir, uid, 0700) {
		return nil, errConfig
	}
	var rt unix.Stat_t
	real, e := filepath.EvalSymlinks(p.RuntimeDir)
	if e != nil || real != p.RuntimeDir || unix.Lstat(p.RuntimeDir, &rt) != nil || rt.Uid != uid || rt.Gid != gid ||
		rt.Mode&unix.S_IFMT != unix.S_IFDIR || (rt.Mode&0777 != 0710 && rt.Mode&0777 != 0750) ||
		!absentFile(filepath.Join(p.RuntimeDir, "worker.sock")) {
		return nil, errConfig
	}
	environment := map[string]string{
		"RTC_GO_PREPARATION_CONTAINER":  "1",
		"RTC_EXPECTED_SOCKET_GID":       strconv.FormatUint(uint64(gid), 10),
		"RTC_EXPECTED_CONNECTOR_UID":    strconv.FormatUint(uint64(p.ConnectorUID), 10),
		"RTC_EXPECTED_REPLAY_RETENTION": strconv.FormatUint(uint64(days), 10),
	}
	volumes := []composeMount{
		strictBind(p.ConfigDir, goConfigMount, false),
		strictBind(p.GoState, goStateMount, false),
		strictBind(p.NativeState, nativeReadOnlyMount, true),
		strictBind(hostReplay, replayMount, true),
		strictBind(p.RuntimeDir, goSocketMount, false),
		strictBind(source.Source, prepRegistrationMount, true),
	}
	if p.LegacyTrust {
		for _, old := range []resolvedService{native, provisioner, connector} {
			if enabled := old.Env["MATRIXRTC_EXPERIMENTAL_INDEPENDENT_GROUP_MEDIA"]; enabled != "" && enabled != "0" && enabled != "false" {
				return nil, errConfig
			}
		}
		pass, ok1 := mountAt(native, legacyPassMount)
		oldPass, ok2 := mountAt(provisioner, legacyPassMount)
		config, ok3 := mountAt(provisioner, legacyConfigMount)
		data, ok4 := mountAt(connector, "/data")
		if !ok1 || !ok2 || !ok3 || !ok4 || pass.Type != "bind" || oldPass.Type != "bind" ||
			!pass.ReadOnly || !oldPass.ReadOnly || pass.Source != oldPass.Source ||
			!composeSafePath(pass.Source) || privateSafePath(pass.Source, false) != nil ||
			config.Type != "bind" || !config.ReadOnly || !composeSafePath(config.Source) || privateSafePath(config.Source, false) != nil ||
			data.Type != "bind" || data.ReadOnly || !composeSafePath(data.Source) || filepath.Join(data.Source, "config.yaml") != config.Source {
			return nil, errConfig
		}
		volumes = append(volumes, strictBind(pass.Source, legacyPassMount, true), strictBind(config.Source, legacyConfigMount, true), strictBind(data.Source, legacyDataMount, true))
		for env, out := range map[string]string{"MATRIX_HOMESERVER": "RTC_NATIVE_MATRIX_HOMESERVER", "MATRIXRTC_SERVER_NAME": "RTC_NATIVE_MATRIX_SERVER"} {
			value := native.Env[env]
			if value != "" && provisioner.Env[env] != "" && provisioner.Env[env] != value {
				return nil, errConfig
			}
			environment[out] = value
		}
	}
	service := map[string]any{
		"profiles":    []string{goPreparationProfile},
		"image":       goWorkerName + ":sha256-" + hash,
		"build":       map[string]any{"context": filepath.Join(p.ArtifactDir, "go-runtime", "worker"), "dockerfile": "Dockerfile", "labels": map[string]string{"org.opencontainers.image.revision": hash}},
		"user":        native.User,
		"init":        true,
		"restart":     "no",
		"entrypoint":  []string{"/usr/local/bin/mautrix-whatsapp-call-worker"},
		"command":     []string{"--prepare-go-migration", goConfigMount + "/migration-plan.json"},
		"environment": environment,
		"volumes":     volumes,
		"read_only":   true, "cap_drop": []string{"ALL"}, "tmpfs": []string{"/tmp:rw,nosuid,nodev,noexec,size=128m"},
		"security_opt": []string{"no-new-privileges:true"},
	}
	return json.MarshalIndent(map[string]any{"services": map[string]any{goPreparationName: service}}, "", "  ")
}

func preparePreparationOverlay(path string) error {
	raw, e := readPrivateFile(path, 16<<10)
	if e != nil {
		return e
	}
	defer clear(raw)
	var p composeCutoverPlan
	if strictjson.Decode(raw, &p, true) != nil || p.Output == path {
		return errConfig
	}
	out, e := renderPreparationCompose(p)
	if e != nil {
		return e
	}
	return durablePrivateCreate(p.Output, append(out, '\n'))
}
