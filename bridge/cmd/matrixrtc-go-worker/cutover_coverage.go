//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

type legacyReadyPair struct {
	User   string `json:"user_id"`
	Device string `json:"device_id"`
}

type nativeCoverageEvidence struct {
	Ready                       []legacyReadyPair `json:"native_ready"`
	Profiles                    string            `json:"profiles_sha256"`
	Approvals                   string            `json:"approvals_sha256"`
	Installed                   string            `json:"installed_policy_sha256"`
	LegacyTrust                 string            `json:"legacy_trust_sha256,omitempty"`
	PreserveCurrentRestrictions bool              `json:"preserve_current_restrictions,omitempty"`
}

// The installer's all-identities migration records the precise private
// native inventory and the operator-approved plans before cutover.
// No native token, recovery secret, or crypto database is read here.
func (d *dockerCutoverDriver) checkNativeCoverage(ctx context.Context) error {
	if d.p.NativeCoverage == "" {
		// Previously generated low-level maintenance plans predate the
		// operator installer's explicit all-identities contract.
		if d.overlay.LegacyTrust {
			return errConfig
		}
		return nil
	}
	raw, err := readPrivateFile(d.p.NativeCoverage, 128<<10)
	if err != nil {
		return errConfig
	}
	defer clear(raw)
	var proved nativeCoverageEvidence
	if strictjson.Decode(raw, &proved, true) != nil || len(proved.Ready) == 0 || len(proved.Ready) > 128 {
		return errConfig
	}
	for name, want := range map[string]string{
		"profiles.json": proved.Profiles, "approval-plan.json": proved.Approvals, "approvals.json": proved.Installed,
	} {
		const planLimit = 8 << 20
		body, err := readPrivateFile(filepath.Join(d.overlay.ConfigDir, name), planLimit)
		if err != nil {
			return errConfig
		}
		match := fullDigest(body) == want
		clear(body)
		if !match {
			return errConfig
		}
	}
	var partition issuePlan
	var ownerPolicy *installedPolicy
	if proved.PreserveCurrentRestrictions {
		if !d.overlay.LegacyTrust {
			return errConfig
		}
		profiles, e := readPrivateFile(filepath.Join(d.overlay.ConfigDir, "profiles.json"), 128<<10)
		if e != nil || strictjson.Decode(profiles, &partition, true) != nil ||
			len(partition.InitialProfiles) != 0 || !validateNativePartition(proved.Ready, partition.Profiles, partition.PreservedNative) {
			return errConfig
		}
		ownerPolicy, e = readPolicy(filepath.Join(d.overlay.ConfigDir, "approvals.json"))
		if e != nil || len(ownerPolicy.ownerRoutes) == 0 {
			return errConfig
		}
	}
	expected := make(map[string]string, len(proved.Ready))
	for _, identity := range proved.Ready {
		if identity.User == "" || identity.Device == "" || expected[identity.User] != "" {
			return errConfig
		}
		expected[identity.User] = identity.Device
	}
	root := filepath.Join(d.overlay.NativeState, "identities")
	if privateDir(root, false) != nil {
		return errConfig
	}
	children, err := os.ReadDir(root)
	if err != nil {
		return errConfig
	}
	for _, child := range children {
		if !child.IsDir() {
			continue
		}
		path := filepath.Join(root, child.Name(), "matrixrtc-ready-v1")
		if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return errConfig
		}
		body, err := readPrivateFile(path, 16<<10)
		if err != nil {
			return errConfig
		}
		var marker nativeReadyIdentity
		err = strictjson.Decode(body, &marker, true)
		clear(body)
		if err != nil || marker.User == "" || marker.Device == "" || expected[marker.User] != marker.Device {
			return errConfig
		}
		delete(expected, marker.User)
	}
	if len(expected) != 0 {
		return errConfig
	}
	if d.overlay.LegacyTrust {
		path := filepath.Join(d.overlay.ConfigDir, legacyTrustWitnessName)
		receipt, err := readPrivateFile(path, 4<<20)
		if err != nil || fullDigest(receipt) != proved.LegacyTrust {
			return errConfig
		}
		var witnesses []legacyTrustWitness
		if strictjson.Decode(receipt, &witnesses, true) != nil || len(witnesses) == 0 || len(witnesses) > 2048 {
			return errConfig
		}
		covered := make(map[legacyReadyPair]bool)
		anchored := map[string]string{}
		selected := map[legacyReadyPair]issueTarget{}
		for _, profile := range partition.Profiles {
			selected[legacyReadyPair{User: profile.User, Device: profile.FallbackDevice}] = profile
		}
		seen := make(map[legacyTrustWitness]bool)
		for _, w := range witnesses {
			if seen[w] {
				continue
			}
			if verifyLegacyTrustWitness(ctx, d.overlay.GoState, d.overlay.NativeState, w) != nil {
				return errConfig
			}
			seen[w] = true
			pair := legacyReadyPair{User: w.Ghost, Device: w.OldDevice}
			covered[pair] = true
			if ownerPolicy != nil {
				profile, active := selected[pair]
				if !active {
					return errConfig
				}
				if w.OwnerMaster != "" {
					valid := false
					for exact := range ownerPolicy.routes {
						if exact.Ghost == profile.User && exact.Login == profile.Login &&
							exact.User == w.Caller && exact.Device == w.Device {
							device := ownerPolicy.devices[[2]string{exact.User, exact.Device}]
							valid = device.OwnerCrossSigned && device.MasterKey == w.OwnerMaster
							if valid {
								break
							}
						}
					}
					if !valid || (anchored[w.Caller] != "" && anchored[w.Caller] != w.OwnerMaster) {
						return errConfig
					}
					anchored[w.Caller] = w.OwnerMaster
				}
			}
		}
		if ownerPolicy == nil {
			if len(covered) != len(proved.Ready) {
				return errConfig
			}
			for _, wanted := range proved.Ready {
				if !covered[wanted] {
					return errConfig
				}
			}
		} else {
			ownerScopes := map[[2]string]bool{}
			for route, master := range ownerPolicy.ownerRoutes {
				if anchored[route.User] != master {
					return errConfig
				}
				ownerScopes[[2]string{route.Login, route.Ghost}] = true
			}
			for pair, profile := range selected {
				if !covered[pair] && !ownerScopes[[2]string{profile.Login, profile.User}] {
					return errConfig
				}
			}
		}
	} else if proved.LegacyTrust != "" {
		return errConfig
	}
	return nil
}
