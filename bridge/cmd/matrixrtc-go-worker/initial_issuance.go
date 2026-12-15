//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"slices"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

type initialProvisionPlan struct {
	GoState      string `json:"go_state_dir"`
	Homeserver   string `json:"homeserver"`
	MatrixServer string `json:"matrix_server_name"`
	FocusServer  string `json:"focus_server_name"`
	Registration string `json:"appservice_registration_file"`
	User         string `json:"user_id"`
	Login        string `json:"login_id"`
	// Optional exact portal binding. These values come from the private
	// operator plan, not the advisory inventory or an untrusted call event.
	PortalRoom  string `json:"portal_room_id,omitempty"`
	PortalRole  string `json:"portal_role,omitempty"`
	PortalOwner string `json:"portal_owner_user_id,omitempty"`
	PortalPeer  string `json:"portal_peer,omitempty"`
	// Supplying the current installation's native root prevents shadowing
	// any existing native identity and never reads its credentials.
	NativeState string `json:"native_state_dir,omitempty"`
}

func readInitialProvisionPlan(path string) (initialProvisionPlan, error) {
	var p initialProvisionPlan
	raw, e := readPrivateFile(path, 16<<10)
	if e != nil {
		return p, e
	}
	defer clear(raw)
	if strictjson.Decode(raw, &p, true) != nil || !p.valid() {
		return initialProvisionPlan{}, errConfig
	}
	return p, nil
}

func (p initialProvisionPlan) valid() bool {
	local, domain, ok := strings.Cut(strings.TrimPrefix(p.User, "@"), ":")
	return ok && strings.HasPrefix(p.User, "@") && local != "" && len(p.User) <= 512 && domain == p.MatrixServer &&
		p.portalBindingValid() && p.Homeserver != "" && p.FocusServer != "" && p.MatrixServer != "" && p.Login != "" && len(p.Login) <= 256 &&
		strings.IndexFunc(p.Login, func(r rune) bool { return r < 32 || r == 127 }) < 0 &&
		strings.IndexFunc(p.User, func(r rune) bool { return r <= 32 || r == 127 }) < 0 &&
		filepath.IsAbs(p.Registration) && filepath.Clean(p.Registration) == p.Registration &&
		filepath.IsAbs(p.GoState) && filepath.Clean(p.GoState) == p.GoState &&
		(p.NativeState == "" || separatedMigrationRoots(p.NativeState, p.GoState))
}

func (p initialProvisionPlan) portalBindingValid() bool {
	if p.PortalRoom == "" {
		return p.PortalOwner == "" && p.PortalRole == "" && p.PortalPeer == ""
	}
	return len(p.PortalRoom) > 1 && len(p.PortalRoom) <= 1024 &&
		strings.HasPrefix(p.PortalRoom, "!") &&
		!strings.ContainsAny(p.PortalRoom, "/\\%?#") &&
		strings.IndexFunc(p.PortalRoom, func(r rune) bool { return r <= 32 || r == 127 }) < 0 &&
		p.PortalPeer != "" && len(p.PortalPeer) <= 512 && isLocalMatrixUser(p.PortalOwner, p.MatrixServer) && p.PortalOwner != p.User &&
		(p.PortalRole == "dm" || p.PortalRole == "aggregate_group" || p.PortalRole == "independent_group")
}

// checkInitialPortalBinding enforces a fresh room/identity proof before
// issuance. It does not derive a connector login or approve a human key.
func (p initialProvisionPlan) checkInitialPortalBinding(ctx context.Context, raw []byte, transport http.RoundTripper, current func() bool) error {
	if p.PortalRoom == "" {
		return nil
	}
	if !current() {
		return errIssuance
	}
	reg, err := parseAppserviceRegistration(raw)
	if err != nil {
		return errIssuance
	}
	bot, namespace, err := eligibleNamespace(reg, p.MatrixServer)
	if err != nil || p.PortalOwner == bot || namespace(p.PortalOwner) ||
		(p.PortalRole == "aggregate_group" && p.User != bot) ||
		(p.PortalRole != "aggregate_group" && !namespace(p.User)) {
		return errIssuance
	}
	authorization, err := p.auth(reg.Token, transport)
	if err != nil {
		return errIssuance
	}
	reader, err := authorization.OpenAppservicePortalReader(ctx, bot)
	if err != nil || !current() {
		return errIssuance
	}
	room, err := reader.RoomState(ctx, p.PortalRoom)
	if err != nil || !current() {
		return errIssuance
	}
	candidate, err := classifyPortalForOwner(room, p.PortalRoom, bot, p.MatrixServer, namespace, p.PortalRole == "independent_group", p.PortalOwner)
	if err != nil || candidate.peer != p.PortalPeer || !current() {
		return errIssuance
	}
	switch p.PortalRole {
	case "dm":
		if candidate.Kind == "dm" && slices.Contains(candidate.Ghosts, p.User) {
			return nil
		}
	case "aggregate_group":
		if candidate.Kind == "group" {
			return nil
		}
	case "independent_group":
		if candidate.Kind == "group" && slices.Contains(candidate.Ghosts, p.User) {
			return nil
		}
	}
	return errIssuance
}

func (p initialProvisionPlan) auth(bearer string, transport http.RoundTripper) (*focus.Authorization, error) {
	policy, e := focus.NewLocalPolicy(p.FocusServer)
	if e != nil {
		return nil, e
	}
	if p.Homeserver == "http://synapse:8008" {
		return focus.NewComposeAuthorization(bearer, policy, transport)
	}
	return focus.NewAuthorization(p.Homeserver, bearer, policy, transport)
}

type initialIssuedProfile struct {
	Plan   initialProvisionPlan `json:"binding"`
	Device string               `json:"device_id"`
}

func initialIssueFolder(p initialProvisionPlan) string {
	tag := sha256.Sum256([]byte(p.User))
	return filepath.Join(p.GoState, "initial-issuance", hex.EncodeToString(tag[:]))
}

func (p initialProvisionPlan) credentials() (string, string) {
	folder := initialIssueFolder(p)
	return filepath.Join(folder, "device-token"), filepath.Join(folder, "pickle-key")
}

// issueInitialGoLogin creates one new device only for the exact explicitly
// approved appservice ghost. One local intent prevents login resubmission
// after an ambiguous response, including a process restart.
func issueInitialGoLogin(ctx context.Context, p initialProvisionPlan, lease *stateLease, transport http.RoundTripper) (initialIssuedProfile, error) {
	var none initialIssuedProfile
	if ctx == nil || ctx.Err() != nil || !p.valid() || !lease.Live() || verifyNoNativeProfileForInitial(p) != nil {
		return none, errIssuance
	}
	current := func() bool { return ctx.Err() == nil && lease.Live() }
	raw, e := readPrivateFile(p.Registration, 128<<10)
	if e != nil {
		return none, e
	}
	defer clear(raw)
	bearer, e := registrationForUser(raw, p.User, p.MatrixServer)
	if e != nil {
		return none, e
	}
	folder := initialIssueFolder(p)
	if privateDir(filepath.Dir(folder), true) != nil || privateDir(folder, true) != nil {
		return none, errIssuance
	}
	intent, path := filepath.Join(folder, "intent.json"), filepath.Join(folder, "issued.json")
	token, pickle := p.credentials()
	read := func() (initialIssuedProfile, error) {
		b, e := readPrivateFile(path, 16<<10)
		if e != nil {
			return none, e
		}
		defer clear(b)
		var d initialIssuedProfile
		if strictjson.Decode(b, &d, true) != nil || d.Plan != p || d.Device == "" || !current() {
			return none, errIssuance
		}
		for _, f := range []string{token, pickle} {
			b, e := readPrivateFile(f, 32<<10)
			clear(b)
			if e != nil {
				return none, e
			}
		}
		return d, nil
	}
	if !absentFile(path) {
		return read()
	}
	if !absentFile(intent) || !absentFile(token) || !absentFile(pickle) {
		return none, errIssuance
	}
	a, e := p.auth(bearer, transport)
	if e != nil {
		return none, e
	}
	if p.checkInitialPortalBinding(ctx, raw, transport, current) != nil || a.CheckUnkeyedGhostForIssuance(ctx, p.User, current) != nil {
		return none, errIssuance
	}
	b, e := json.Marshal(p)
	if e != nil || durablePrivateCreate(intent, b) != nil || !current() {
		return none, errIssuance
	}
	if a.CheckUnkeyedGhostForIssuance(ctx, p.User, current) != nil || verifyNoNativeProfileForInitial(p) != nil ||
		p.checkInitialPortalBinding(ctx, raw, transport, current) != nil {
		return none, errIssuance
	}
	newDevice, e := a.IssueFirstAppserviceDevice(ctx, p.User, current)
	if e != nil || !current() {
		return none, errors.Join(errIssuance, e)
	}
	auth, e := p.auth(newDevice.Token(), transport)
	if e != nil {
		return none, e
	}
	lane, e := auth.OpenDeviceProvisioning(ctx, p.User, newDevice.Device, current)
	if e != nil || lane.VerifyInitialSoleDevice(ctx) != nil || !current() {
		return none, errIssuance
	}
	var randomness [32]byte
	if _, e = rand.Read(randomness[:]); e != nil {
		return none, e
	}
	defer clear(randomness[:])
	text := []byte(base64.RawStdEncoding.EncodeToString(randomness[:]))
	defer clear(text)
	access := []byte(newDevice.Token())
	defer clear(access)
	if durablePrivateCreate(token, access) != nil || durablePrivateCreate(pickle, text) != nil {
		return none, errIssuance
	}
	b, e = json.Marshal(initialIssuedProfile{Plan: p, Device: newDevice.Device})
	if e != nil || durablePrivateCreate(path, b) != nil {
		return none, errIssuance
	}
	return read()
}

func verifyNoNativeProfileForInitial(p initialProvisionPlan) error {
	if p.NativeState == "" {
		return nil
	}
	if privateDir(p.NativeState, false) != nil {
		return errIssuance
	}
	identities := filepath.Join(p.NativeState, "identities")
	if absentFile(identities) {
		return nil
	}
	if privateDir(identities, false) != nil {
		return errIssuance
	}
	// This is the native worker's existing per-user directory binding,
	// shared with observeNativeRecovery. A pending profile also blocks.
	tag := sha256.Sum256([]byte(p.User))
	if !absentFile(filepath.Join(identities, hex.EncodeToString(tag[:]))) {
		return errIssuance
	}
	return nil
}
