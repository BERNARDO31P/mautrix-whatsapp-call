//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

const connectorArtifact = "bridge/mautrix-whatsapp-call-bridge"
const connectorTarget = "/usr/bin/mautrix-whatsapp"

type detachedConnector struct {
	Project       string `json:"project"`
	ImageID       string `json:"image_id"`
	DataDirectory string `json:"data_directory"`
	BinarySHA     string `json:"binary_sha256"`
	GID           uint32 `json:"original_gid"`
}

var sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

func noMountTarget(s resolvedService, target string) bool {
	for _, m := range s.Mounts {
		if m.Target == target {
			return false
		}
	}
	return true
}

// The installer has checked the actual stock connector's identity, data mount,
// baseline and isolated version. The renderer independently checks the pinned
// artifact and base model before using this exact proof in the replacement.
func detachedConnectorDocument(p composeCutoverPlan, connector resolvedService, group uint32) (map[string]any, error) {
	d := p.Detached
	if d == nil || !projectNamePattern.MatchString(d.Project) || !immutableImageID.MatchString(d.ImageID) ||
		!sha256Pattern.MatchString(d.BinarySHA) || !composeSafePath(d.DataDirectory) || p.ConnectorUID == 0 ||
		group == 0 || !noMountTarget(connector, existingSocketMount) || !noMountTarget(connector, connectorTarget) {
		return nil, errConfig
	}
	data, ok := mountAt(connector, "/data")
	if !ok || data.Type != "bind" || data.ReadOnly || data.Source != d.DataDirectory {
		return nil, errConfig
	}
	real, err := filepath.EvalSymlinks(d.DataDirectory)
	if err != nil || real != d.DataDirectory {
		return nil, errConfig
	}
	if st, err := os.Stat(real); err != nil || !st.IsDir() {
		return nil, errConfig
	}
	stage := filepath.Join(p.ConfigDir, "connector-staging", "stage-receipt.json")
	raw, err := readPrivateFile(stage, 16<<10)
	var observed detachedConnector
	if err != nil || strictjson.Decode(raw, &observed, true) != nil || observed != *d {
		return nil, errConfig
	}
	rec := filepath.Join(p.ArtifactDir, "BUILD-RECORD.json")
	binary := filepath.Join(p.ArtifactDir, connectorArtifact)
	if privateSafePath(rec, false) != nil || privateSafePath(binary, true) != nil {
		return nil, errConfig
	}
	if fi, e := os.Stat(rec); e != nil || fi.Size() <= 0 || fi.Size() > 12<<10 {
		return nil, errConfig
	}
	record, err := os.ReadFile(rec)
	var meta struct {
		Schema      int               `json:"schema"`
		BridgeBase  string            `json:"bridge_base_revision"`
		Executables map[string]string `json:"executables"`
	}
	if err != nil || strictjson.Decode(record, &meta, false) != nil || meta.Schema != 2 ||
		len(meta.BridgeBase) != 40 || meta.Executables[connectorArtifact] != d.BinarySHA {
		return nil, errConfig
	}
	f, err := os.Open(binary)
	if err != nil {
		return nil, errConfig
	}
	defer f.Close()
	e, err := elf.NewFile(f)
	if err != nil || e.Class != elf.ELFCLASS64 || e.Data != elf.ELFDATA2LSB || e.Machine != elf.EM_X86_64 || e.Type != elf.ET_EXEC || len(e.Progs) == 0 {
		return nil, errConfig
	}
	for _, prog := range e.Progs {
		if prog.Type == elf.PT_INTERP {
			return nil, errConfig
		}
	}
	const max = 96 << 20
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, max+1))
	if err != nil || n <= 0 || n > max || !bytes.Equal([]byte(hex.EncodeToString(h.Sum(nil))), []byte(d.BinarySHA)) {
		return nil, errConfig
	}
	gid := strconv.FormatUint(uint64(group), 10)
	return map[string]any{
		"image": rollbackImageTag(d.Project, d.ImageID), "pull_policy": "never",
		"user":        strconv.FormatUint(uint64(p.ConnectorUID), 10) + ":" + strconv.FormatUint(uint64(d.GID), 10),
		"working_dir": "/data", "entrypoint": []string{connectorTarget}, "command": []string{"-c", "/data/config.yaml"},
		"group_add": []string{gid}, "environment": map[string]string{"GID": gid},
		"volumes":    []composeMount{strictBind(binary, connectorTarget, true), strictBind(p.RuntimeDir, existingSocketMount, false)},
		"depends_on": map[string]any{goWorkerName: map[string]string{"condition": "service_healthy"}},
	}, nil
}
