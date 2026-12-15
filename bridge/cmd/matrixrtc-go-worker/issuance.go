//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"gopkg.in/yaml.v3"
)

var errIssuance = errors.New("could not establish exactly one new MatrixRTC device; do not discard an outstanding issuance intent")

type issuePlan struct {
	GoState         string                    `json:"go_state_dir"`
	NativeState     string                    `json:"native_state_dir"`
	Homeserver      string                    `json:"homeserver"`
	MatrixServer    string                    `json:"matrix_server_name"`
	FocusServer     string                    `json:"focus_server_name"`
	Registration    string                    `json:"appservice_registration_file"`
	Profiles        []issueTarget             `json:"profiles"`
	PreservedNative []preservedNativeIdentity `json:"preserved_native,omitempty"`
	InitialProfiles []string                  `json:"initial_profile_plans,omitempty"`
	Shadow          *shadowSettings           `json:"shadow,omitempty"`
}

type issueTarget struct {
	Login          string `json:"login_id"`
	User           string `json:"user_id"`
	FallbackDevice string `json:"fallback_device_id"`
	ApprovedMaster string `json:"approved_master_key"`
}

func readIssuePlan(path string) (issuePlan, error) {
	return readIssuePlanMode(path, false)
}

func readIssuePlanMode(path string, clean bool) (issuePlan, error) {
	var p issuePlan
	raw, e := readPrivateFile(path, 128<<10)
	if e != nil {
		return p, errConfig
	}
	defer clear(raw)
	if strictjson.Decode(raw, &p, true) != nil || len(p.Profiles)+len(p.InitialProfiles) == 0 || len(p.Profiles)+len(p.InitialProfiles)+len(p.PreservedNative) > 128 ||
		(len(p.InitialProfiles) != 0 && p.Shadow == nil) ||
		p.Homeserver == "" || p.FocusServer == "" || p.MatrixServer == "" ||
		!filepath.IsAbs(p.Registration) || filepath.Clean(p.Registration) != p.Registration ||
		(!clean && !separatedMigrationRoots(p.NativeState, p.GoState)) ||
		(clean && (p.NativeState != "" || len(p.Profiles) != 0 || len(p.PreservedNative) != 0 || privateDir(p.GoState, false) != nil)) {
		return issuePlan{}, errConfig
	}
	seen := map[string]bool{}
	for _, d := range p.Profiles {
		_, domain, found := strings.Cut(strings.TrimPrefix(d.User, "@"), ":")
		master, e := base64.RawStdEncoding.Strict().DecodeString(d.ApprovedMaster)
		if !strings.HasPrefix(d.User, "@") || !found || domain != p.MatrixServer || len(d.User) > 512 ||
			d.Login == "" || len(d.Login) > 256 || strings.IndexByte(d.Login, 0) >= 0 || d.FallbackDevice == "" ||
			seen[d.User] || e != nil || len(master) != 32 || bytes.Equal(master, make([]byte, 32)) {
			return issuePlan{}, errConfig
		}
		seen[d.User] = true
	}
	paths := map[string]bool{}
	for _, path := range p.InitialProfiles {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || paths[path] {
			return issuePlan{}, errConfig
		}
		paths[path] = true
	}
	return p, nil
}

type appserviceRegistration struct {
	Token  string `yaml:"as_token"`
	Sender string `yaml:"sender_localpart"`
	Scopes struct {
		Users []struct {
			Exclusive bool   `yaml:"exclusive"`
			Regex     string `yaml:"regex"`
		} `yaml:"users"`
	} `yaml:"namespaces"`
}

// noAppserviceYAMLAliases keeps the credential document bounded and rejects
// duplicate/merged keys, including ones outside the small subset we consume.
func noAppserviceYAMLAliases(n *yaml.Node, depth int, spent *int) bool {
	*spent = *spent + 1
	if n == nil || depth >= 24 || *spent > 8192 || n.Kind == yaml.AliasNode || n.Anchor != "" {
		return false
	}
	if n.Kind == yaml.MappingNode {
		if len(n.Content)%2 != 0 {
			return false
		}
		keys := make(map[string]bool, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			key := n.Content[i]
			if key.Kind != yaml.ScalarNode || key.Tag != "!!str" || key.Value == "<<" || keys[key.Value] {
				return false
			}
			keys[key.Value] = true
		}
	}
	for _, part := range n.Content {
		if !noAppserviceYAMLAliases(part, depth+1, spent) {
			return false
		}
	}
	return true
}

func parseAppserviceRegistration(raw []byte) (appserviceRegistration, error) {
	var tree, extra yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	visited := 0
	if len(raw) > 128<<10 || dec.Decode(&tree) != nil || !noAppserviceYAMLAliases(&tree, 0, &visited) || !errors.Is(dec.Decode(&extra), io.EOF) {
		return appserviceRegistration{}, errConfig
	}
	var reg appserviceRegistration
	if tree.Decode(&reg) != nil || reg.Token == "" || len(reg.Token) > 4096 ||
		strings.IndexFunc(reg.Token, func(r rune) bool { return r <= ' ' || r >= 127 }) >= 0 ||
		reg.Sender == "" || strings.ContainsAny(reg.Sender, ":@") || len(reg.Scopes.Users) > 256 {
		return appserviceRegistration{}, errConfig
	}
	return reg, nil
}

func registrationForUser(raw []byte, user, server string) (string, error) {
	reg, err := parseAppserviceRegistration(raw)
	if err != nil {
		return "", err
	}
	if user == "@"+reg.Sender+":"+server {
		return reg.Token, nil
	}
	for _, v := range reg.Scopes.Users {
		if !v.Exclusive || v.Regex == "" || len(v.Regex) > 1024 {
			continue
		}
		r, e := regexp.Compile(`\A(?:` + v.Regex + `)\z`)
		if e != nil {
			return "", errConfig
		}
		if r.MatchString(user) {
			return reg.Token, nil
		}
	}
	return "", errConfig
}

func durablePrivateCreate(path string, body []byte) error {
	file, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return e
	}
	_, put := file.Write(body)
	e = errors.Join(put, file.Sync(), file.Close())
	if e != nil {
		return e
	}
	dir, e := os.Open(filepath.Dir(path))
	if e != nil {
		return e
	}
	return errors.Join(dir.Sync(), dir.Close())
}

type issuedProfile struct {
	Target  issueTarget  `json:"approved_target"`
	Home    string       `json:"homeserver"`
	Profile deviceConfig `json:"profile"`
}

// issueReplacement creates only a new, server-named device for one exact
// locally approved native identity. A successful completion can be read
// again without logging in. An uncertain issuance is never retried.
func issueReplacement(ctx context.Context, p issuePlan, target issueTarget) (string, error) {
	return issueReplacementTransport(ctx, p, target, nil)
}

func issueReplacementTransport(ctx context.Context, p issuePlan, target issueTarget, transport http.RoundTripper) (string, error) {
	if ctx == nil || ctx.Err() != nil {
		return "", errConfig
	}
	source, e := observeNativeRecovery(p.GoState, target.User, target.FallbackDevice, p.NativeState)
	if e != nil {
		return "", e
	}
	raw, e := readPrivateFile(p.Registration, 128<<10)
	if e != nil {
		return "", errConfig
	}
	defer clear(raw)
	token, e := registrationForUser(raw, target.User, p.MatrixServer)
	if e != nil {
		return "", e
	}
	policy, e := focus.NewLocalPolicy(p.FocusServer)
	if e != nil {
		return "", errConfig
	}
	newAuthorization := func(bearer string) (*focus.Authorization, error) {
		if p.Homeserver == "http://synapse:8008" {
			return focus.NewComposeAuthorization(bearer, policy, transport)
		}
		return focus.NewAuthorization(p.Homeserver, bearer, policy, transport)
	}
	authority, e := newAuthorization(token)
	if e != nil {
		return "", errConfig
	}
	lease, e := openStateLease(p.GoState)
	if e != nil {
		return "", e
	}
	defer lease.Close()
	root := filepath.Join(p.GoState, "issuance")
	if e = privateDir(root, true); e != nil {
		return "", e
	}
	tag := sha256.Sum256([]byte(target.Login + "\x00" + target.User))
	folder := filepath.Join(root, hex.EncodeToString(tag[:]))
	if e = privateDir(folder, true); e != nil {
		return "", e
	}
	intent := filepath.Join(folder, "intent.json")
	complete := filepath.Join(folder, "profile.json")
	tokenFile, keyFile := filepath.Join(folder, "device-token"), filepath.Join(folder, "pickle-key")
	if !absentFile(complete) {
		if _, e := readIssuedProfile(p, target); e != nil {
			return "", e
		}
		return complete, nil
	}
	if !absentFile(intent) || !absentFile(complete) || !absentFile(tokenFile) || !absentFile(keyFile) {
		return "", errIssuance
	}
	live := func() bool { return ctx.Err() == nil && lease.Live() }
	fallbackKeys, e := authority.QueryExactDeviceKeys(ctx, map[string]string{target.User: target.FallbackDevice}, live)
	if e != nil {
		return "", errIssuance
	}
	if _, e := trust.CheckOwnerSignedWithPinnedMaster(fallbackKeys, target.User, target.FallbackDevice, target.ApprovedMaster); e != nil {
		return "", errIssuance
	}
	body, e := json.Marshal(struct {
		Target issueTarget `json:"approved_target"`
		Home   string      `json:"homeserver"`
	}{target, p.Homeserver})
	if e != nil || durablePrivateCreate(intent, body) != nil {
		return "", errIssuance
	}
	fresh, e := authority.IssueFreshAppserviceDevice(ctx, target.User, target.FallbackDevice, live)
	if e != nil || !live() {
		return "", errors.Join(errIssuance, e)
	}
	account, e := newAuthorization(fresh.Token())
	if e != nil {
		return "", errIssuance
	}
	if _, e := account.OpenDeviceProvisioning(ctx, target.User, fresh.Device, live); e != nil || !live() {
		return "", errIssuance
	}
	after, e := observeNativeRecovery(p.GoState, target.User, target.FallbackDevice, p.NativeState)
	if e != nil || after != source {
		return "", errIssuance
	}
	var pickle [32]byte
	if _, e := rand.Read(pickle[:]); e != nil {
		return "", errIssuance
	}
	defer clear(pickle[:])
	encoded := []byte(base64.RawStdEncoding.EncodeToString(pickle[:]))
	defer clear(encoded)
	secret := []byte(fresh.Token())
	defer clear(secret)
	if durablePrivateCreate(keyFile, encoded) != nil || durablePrivateCreate(tokenFile, secret) != nil {
		return "", errIssuance
	}
	d := deviceConfig{Login: target.Login, User: target.User, Device: fresh.Device, FallbackDevice: target.FallbackDevice,
		Account: hex.EncodeToString(tag[:]), ApprovedMaster: target.ApprovedMaster, TokenFile: tokenFile, PickleFile: keyFile}
	visible, e := json.Marshal(issuedProfile{Target: target, Home: p.Homeserver, Profile: d})
	if e != nil || durablePrivateCreate(complete, visible) != nil {
		return "", errIssuance
	}
	return complete, nil
}

func readIssuedProfile(p issuePlan, target issueTarget) (deviceConfig, error) {
	h := sha256.Sum256([]byte(target.Login + "\x00" + target.User))
	tag := hex.EncodeToString(h[:])
	folder := filepath.Join(p.GoState, "issuance", tag)
	if privateDir(folder, false) != nil {
		return deviceConfig{}, errIssuance
	}
	raw, e := readPrivateFile(filepath.Join(folder, "profile.json"), 16<<10)
	if e != nil {
		return deviceConfig{}, errIssuance
	}
	defer clear(raw)
	var exists issuedProfile
	if strictjson.Decode(raw, &exists, true) != nil || exists.Target != target || exists.Home != p.Homeserver ||
		exists.Profile.Login != target.Login || exists.Profile.User != target.User || exists.Profile.ApprovedMaster != target.ApprovedMaster ||
		exists.Profile.InitialOnly || exists.Profile.FallbackDevice != target.FallbackDevice || exists.Profile.Device == "" || exists.Profile.Device == target.FallbackDevice ||
		exists.Profile.TokenFile != filepath.Join(folder, "device-token") || exists.Profile.PickleFile != filepath.Join(folder, "pickle-key") ||
		exists.Profile.Account != tag {
		return deviceConfig{}, errIssuance
	}
	for _, file := range []string{exists.Profile.TokenFile, exists.Profile.PickleFile} {
		data, e := readPrivateFile(file, 32<<10)
		clear(data)
		if e != nil {
			return deviceConfig{}, errIssuance
		}
	}
	return exists.Profile, nil
}
