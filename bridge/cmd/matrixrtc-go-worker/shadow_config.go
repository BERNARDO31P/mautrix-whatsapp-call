//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
)

type shadowSettings struct {
	Socket              string                             `json:"socket"`
	SocketPolicy        *workeripc.LocalWorkerSocketPolicy `json:"socket_policy"`
	ReplayDir           string                             `json:"replay_dir"`
	ReplayRetentionDays uint16                             `json:"native_replay_retention_days"`
	ApprovalFile        string                             `json:"approval_file"`
	FFmpeg              string                             `json:"ffmpeg,omitempty"`
}

// prepareShadowConfig is intentionally off even with all identities issued.
// Only public identity descriptors and private file paths go into the JSON.
func prepareShadowConfig(p issuePlan, output string) error {
	if !absentFile(output) {
		return errConfig
	}
	c, e := makeShadowConfig(p, output)
	if e != nil {
		return e
	}
	return writeGoConfig(output, c, false)
}

func makeShadowConfig(p issuePlan, output string) (config, error) {
	if p.Shadow == nil || !filepath.IsAbs(output) || filepath.Clean(output) != output ||
		privateDir(filepath.Dir(output), false) != nil || within(p.NativeState, output) {
		return config{}, errConfig
	}
	s := p.Shadow
	if s.SocketPolicy == nil || filepath.Dir(s.ApprovalFile) != filepath.Dir(output) || s.ApprovalFile == output ||
		!filepath.IsAbs(s.ApprovalFile) || filepath.Clean(s.ApprovalFile) != s.ApprovalFile ||
		(s.FFmpeg != "" && !filepath.IsAbs(s.FFmpeg)) {
		return config{}, errConfig
	}
	c := config{StateDir: p.GoState, Socket: s.Socket, SocketPolicy: s.SocketPolicy, ApprovalFile: s.ApprovalFile,
		ServerName: p.FocusServer, Homeserver: p.Homeserver, FFmpeg: s.FFmpeg, ReplayDir: s.ReplayDir, ReplayRetentionDays: s.ReplayRetentionDays}
	if !c.socketContract() || (p.NativeState != "" && verifySharedNativeReplay(c, p.NativeState) != nil) ||
		(p.NativeState == "" && (len(p.Profiles) != 0 || verifyFreshGoReplay(c) != nil)) {
		return config{}, errConfig
	}
	used := map[string]bool{}
	for _, target := range p.Profiles {
		d, e := readIssuedProfile(p, target)
		if e != nil {
			return config{}, e
		}
		if used[d.User] {
			return config{}, errConfig
		}
		used[d.User] = true
		c.Profiles = append(c.Profiles, d)
	}
	for _, path := range p.InitialProfiles {
		initial, e := readInitialProvisionPlan(path)
		if e != nil || initial.GoState != p.GoState || initial.NativeState != p.NativeState ||
			initial.Homeserver != p.Homeserver || initial.FocusServer != p.FocusServer ||
			initial.MatrixServer != p.MatrixServer || initial.Registration != p.Registration || used[initial.User] {
			return config{}, errConfig
		}
		d, e := readPreparedInitialProfile(initial)
		if e != nil {
			return config{}, e
		}
		used[d.User] = true
		c.Profiles = append(c.Profiles, d)
	}
	if len(c.Profiles) == 0 || len(c.Profiles) > 128 {
		return config{}, errConfig
	}
	return c, nil
}

func enabledCandidate(c config, policy *installedPolicy) (config, error) {
	if c.EnableCalls || c.EnableGroups {
		return config{}, errConfig
	}
	return prospectiveEnabledConfig(c, policy)
}

func prospectiveEnabledConfig(c config, policy *installedPolicy) (config, error) {
	if policy == nil {
		return config{}, errConfig
	}
	c.EnableCalls = true
	// Routes allow ordinary group calls. Only deliberately configured
	// publishers opt into switching away from the aggregate.
	c.EnableGroups = len(policy.publishers) != 0
	if e := verifyCutoverCoverage(c, policy); e != nil {
		return config{}, e
	}
	return c, nil
}

// prepareEnabledConfig writes a separate output only after readiness checks.
// It cannot overwrite the disabled shadow file or select either backend.
func prepareEnabledConfig(ctx context.Context, c config, source, output, fallback string, retention uint16) error {
	if !filepath.IsAbs(source) || !filepath.IsAbs(output) || filepath.Clean(output) != output ||
		filepath.Dir(output) != filepath.Dir(source) || output == source || output == c.ApprovalFile ||
		!absentFile(output) || within(fallback, output) || privateDir(filepath.Dir(output), false) != nil {
		return errConfig
	}
	policy, e := readPolicy(c.ApprovalFile)
	if e != nil {
		return e
	}
	next, e := enabledCandidate(c, policy)
	if e != nil {
		return e
	}
	if e = verifyCutover(ctx, next, fallback, retention); e != nil {
		return e
	}
	if _, e = verifyUnchangedApproval(c, policy); e != nil {
		return e
	}
	return writeGoConfig(output, next, false)
}

func writeGoConfig(output string, c config, permitSame bool) error {
	data, e := json.MarshalIndent(c, "", "  ")
	if e != nil {
		return errConfig
	}
	data = append(data, '\n')
	if permitSame && !absentFile(output) {
		old, e := readPrivateFile(output, 128<<10)
		if e != nil || !bytes.Equal(old, data) {
			return errConfig
		}
		return nil
	}
	return durablePrivateCreate(output, data)
}
