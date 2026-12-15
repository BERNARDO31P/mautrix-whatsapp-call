//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
	"golang.org/x/sys/unix"
)

var errConfig = errors.New("Go MatrixRTC worker configuration or private state is invalid")

type config struct {
	StateDir            string                             `json:"state_dir"`
	Socket              string                             `json:"socket"`
	SocketPolicy        *workeripc.LocalWorkerSocketPolicy `json:"socket_policy,omitempty"`
	ApprovalFile        string                             `json:"approval_file"`
	ServerName          string                             `json:"focus_server_name"`
	Homeserver          string                             `json:"homeserver"`
	FFmpeg              string                             `json:"ffmpeg"`
	EnableCalls         bool                               `json:"enable_calls"`
	ReplayDir           string                             `json:"replay_dir,omitempty"`
	ReplayRetentionDays uint16                             `json:"replay_retention_days,omitempty"`
	EnableGroups        bool                               `json:"enable_independent_groups,omitempty"`
	Profiles            []deviceConfig                     `json:"profiles"`
}

type deviceConfig struct {
	Login          string `json:"login_id"`
	User           string `json:"user_id"`
	Device         string `json:"device_id"`
	FallbackDevice string `json:"fallback_device_id,omitempty"`
	InitialOnly    bool   `json:"initial_only,omitempty"`
	Account        string `json:"account_id"`
	ApprovedMaster string `json:"approved_master_key"`
	TokenFile      string `json:"token_file"`
	PickleFile     string `json:"pickle_key_file"`
}

func readPrivateFile(path string, max int64) ([]byte, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || max < 1 {
		return nil, errConfig
	}
	resolved, e := filepath.EvalSymlinks(path)
	if e != nil || resolved != path {
		return nil, errConfig
	}
	fd, e := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if e != nil {
		return nil, errConfig
	}
	file := os.NewFile(uintptr(fd), "private Go MatrixRTC input")
	defer file.Close()
	info, e := file.Stat()
	var meta unix.Stat_t
	if e != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() < 1 || info.Size() > max ||
		unix.Fstat(fd, &meta) != nil || meta.Uid != uint32(os.Geteuid()) {
		return nil, errConfig
	}
	raw, e := io.ReadAll(io.LimitReader(file, max+1))
	if e != nil || len(raw) == 0 || int64(len(raw)) > max {
		return nil, errConfig
	}
	return raw, nil
}

func privateDir(path string, create bool) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return errConfig
	}
	if create {
		if e := os.Mkdir(path, 0700); e != nil && !errors.Is(e, os.ErrExist) {
			return errConfig
		}
	}
	exact, e := filepath.EvalSymlinks(path)
	var s unix.Stat_t
	if e != nil || exact != path || unix.Lstat(path, &s) != nil || s.Uid != uint32(os.Geteuid()) ||
		s.Mode&unix.S_IFMT != unix.S_IFDIR || s.Mode&0077 != 0 {
		return errConfig
	}
	return nil
}

func within(base, file string) bool {
	if !filepath.IsAbs(file) || filepath.Clean(file) != file || !filepath.IsAbs(base) || filepath.Clean(base) != base {
		return false
	}
	r, e := filepath.Rel(base, file)
	return e == nil && r != "." && r != ".." && !strings.HasPrefix(r, ".."+string(filepath.Separator))
}

// socketContract keeps the group-accessible runtime volume separate
// from the owner's device stores, approvals, and private state files.
func (c config) socketContract() bool {
	if !filepath.IsAbs(c.StateDir) || filepath.Clean(c.StateDir) != c.StateDir ||
		!filepath.IsAbs(c.Socket) || filepath.Clean(c.Socket) != c.Socket || len(c.Socket) >= 104 {
		return false
	}
	if c.SocketPolicy == nil {
		return within(c.StateDir, c.Socket)
	}
	dir := filepath.Dir(c.Socket)
	return c.SocketPolicy.Valid() && dir != c.StateDir && !within(c.StateDir, dir) && !within(dir, c.StateDir)
}

func (c config) replayContract() bool {
	if c.ReplayRetentionDays > 3650 {
		return false
	}
	if c.ReplayDir == "" {
		return true
	}
	if c.ReplayRetentionDays == 0 || !filepath.IsAbs(c.ReplayDir) || filepath.Clean(c.ReplayDir) != c.ReplayDir ||
		filepath.Base(c.ReplayDir) != "seen-calls" || c.ReplayDir == c.StateDir || within(c.ReplayDir, c.StateDir) ||
		(within(c.StateDir, c.ReplayDir) && c.ReplayDir != filepath.Join(c.StateDir, "seen-calls")) {
		return false
	}
	socketDir := filepath.Dir(c.Socket)
	return !within(c.ReplayDir, c.Socket) && !(c.SocketPolicy != nil && (c.ReplayDir == socketDir || within(socketDir, c.ReplayDir)))
}

func loadConfig(path string) (config, error) {
	raw, e := readPrivateFile(path, 128*1024)
	if e != nil {
		return config{}, e
	}
	defer clear(raw)
	var c config
	if strictjson.Decode(raw, &c, true) != nil || !c.socketContract() || !c.replayContract() ||
		!filepath.IsAbs(c.ApprovalFile) || c.ServerName == "" || c.Homeserver == "" ||
		(c.FFmpeg != "" && !filepath.IsAbs(c.FFmpeg)) || len(c.Profiles) > 128 || (c.EnableCalls && len(c.Profiles) == 0) || c.EnableGroups && !c.EnableCalls {
		return config{}, errConfig
	}
	seenLogin, seenAccount, seenDevices := map[[2]string]bool{}, map[string]bool{}, map[[2]string]bool{}
	for _, d := range c.Profiles {
		decoded, e := base64.RawStdEncoding.Strict().DecodeString(d.ApprovedMaster)
		login, device := [2]string{d.Login, d.User}, [2]string{d.User, d.Device}
		if d.Login == "" || len(d.Login) > 256 || !strings.HasPrefix(d.User, "@") || !strings.Contains(d.User, ":") ||
			d.Device == "" || d.InitialOnly != (d.FallbackDevice == "") || d.Device == d.FallbackDevice || d.Account == "" || len(d.Account) > 256 ||
			e != nil || len(decoded) != 32 || !filepath.IsAbs(d.TokenFile) || !filepath.IsAbs(d.PickleFile) ||
			seenLogin[login] || seenDevices[device] || seenAccount[d.Account] {
			return config{}, errConfig
		}
		seenLogin[login], seenDevices[device], seenAccount[d.Account] = true, true, true
	}
	return c, nil
}

type legacyDeviceScope struct {
	Login string `json:"login_id"`
	Ghost string `json:"ghost_mxid"`
}

type trustEntry struct {
	User             string              `json:"user_id"`
	Device           string              `json:"device_id"`
	Master           string              `json:"master_key"`
	Signed           json.RawMessage     `json:"signed_device"`
	DirectVerified   bool                `json:"direct_verified"`
	OwnerCrossSigned bool                `json:"owner_cross_signed"`
	LegacyScopes     []legacyDeviceScope `json:"legacy_scopes,omitempty"`
}
type allowedRoute struct {
	Login     string `json:"login_id"`
	Ghost     string `json:"ghost_mxid"`
	Room      string `json:"room_id"`
	Slot      string `json:"slot_id"`
	User      string `json:"expected_user_mxid"`
	Device    string `json:"expected_device"`
	Bot       string `json:"bridge_bot_mxid"`
	Provider  string `json:"peer"`
	Group     bool   `json:"group"`
	Direction string `json:"direction"`
}

func (a allowedRoute) exact() workeripc.BridgeRoomRoute {
	return workeripc.BridgeRoomRoute{Login: a.Login, Ghost: a.Ghost, Room: a.Room, Slot: a.Slot, User: a.User, Device: a.Device,
		Bot: a.Bot, Provider: a.Provider, Group: a.Group, Direction: a.Direction}
}

type allowedGroupPublisher struct {
	Login        string `json:"login_id"`
	Room         string `json:"room_id"`
	Slot         string `json:"slot_id"`
	GroupJID     string `json:"group_jid"`
	ProviderUser string `json:"provider_user"`
	Ghost        string `json:"ghost_mxid"`
	MatrixDevice string `json:"matrix_device"`
}

func (a allowedGroupPublisher) exact() workeripc.GroupPublisherPrincipal {
	return workeripc.GroupPublisherPrincipal{Login: a.Login, Room: a.Room, Slot: a.Slot, GroupJID: a.GroupJID,
		ProviderUser: a.ProviderUser, Ghost: a.Ghost, MatrixDevice: a.MatrixDevice}
}

// A call link creates a one-use exclusive Matrix room. Approve the exact
// local login, bot and client device rather than a room not yet created.
// Only the authenticated connector can send the scoped call-link request.
type allowedCallLink struct {
	Login  string `json:"login_id"`
	Bot    string `json:"bridge_bot_mxid"`
	User   string `json:"expected_user_mxid"`
	Device string `json:"expected_device"`
}

func validLinkSelector(s string, max int) bool {
	return s != "" && len(s) <= max && !strings.ContainsAny(s, "/\\*") &&
		strings.IndexFunc(s, func(r rune) bool { return r <= 32 || r == 127 }) < 0
}

func validLinkAccount(s string) bool {
	local, server, ok := strings.Cut(strings.TrimPrefix(s, "@"), ":")
	return strings.HasPrefix(s, "@") && ok && local != "" && server != "" && validLinkSelector(s, 512)
}

type policyDocument struct {
	Revision        uint64                  `json:"revision"`
	Devices         []trustEntry            `json:"devices"`
	Routes          []allowedRoute          `json:"routes"`
	OwnerRoutes     []installedOwnerRoute   `json:"owner_routes,omitempty"`
	CallLinks       []allowedCallLink       `json:"call_links,omitempty"`
	GroupPublishers []allowedGroupPublisher `json:"group_publishers,omitempty"`
}
type installedPolicy struct {
	revision     uint64
	devices      map[[2]string]trust.ValidatedDevice
	deviceScopes map[[2]string]map[legacyDeviceScope]bool
	routes       map[workeripc.BridgeRoomRoute]workeripc.BridgeRoomRoute
	ownerRoutes  map[workeripc.BridgeRoomRoute]string
	callLinks    map[allowedCallLink]bool
	incoming     map[workeripc.BridgeRoomRoute][]string
	publishers   map[workeripc.GroupPublisherPrincipal]workeripc.GroupPublisherPrincipal
}
type policyStore struct {
	current atomic.Pointer[installedPolicy]
}

func readPolicy(path string) (*installedPolicy, error) {
	raw, e := readPrivateFile(path, 8*1024*1024)
	if e != nil {
		return nil, e
	}
	defer clear(raw)
	return parseInstalledPolicy(raw)
}

func parseInstalledPolicy(raw []byte) (*installedPolicy, error) {
	var d policyDocument
	if strictjson.Decode(raw, &d, true) != nil || d.Revision == 0 || len(d.Devices) > 1024 || len(d.Routes)+len(d.OwnerRoutes) > 2048 || len(d.CallLinks) > 256 || len(d.GroupPublishers) > 4096 {
		return nil, errConfig
	}
	p := &installedPolicy{revision: d.Revision, devices: make(map[[2]string]trust.ValidatedDevice, len(d.Devices)),
		deviceScopes: make(map[[2]string]map[legacyDeviceScope]bool),
		routes:       make(map[workeripc.BridgeRoomRoute]workeripc.BridgeRoomRoute, len(d.Routes)*2),
		ownerRoutes:  make(map[workeripc.BridgeRoomRoute]string, len(d.OwnerRoutes)),
		callLinks:    make(map[allowedCallLink]bool, len(d.CallLinks)),
		incoming:     make(map[workeripc.BridgeRoomRoute][]string),
		publishers:   make(map[workeripc.GroupPublisherPrincipal]workeripc.GroupPublisherPrincipal, len(d.GroupPublishers))}
	for _, d := range d.Devices {
		key := [2]string{d.User, d.Device}
		if d.User == "" || d.Device == "" || d.Device == "*" || len(d.Signed) == 0 || len(d.Signed) > 16*1024 ||
			(!d.DirectVerified && !d.OwnerCrossSigned) || p.devices[key].User != "" {
			return nil, errConfig
		}
		p.devices[key] = trust.ValidatedDevice{User: d.User, Device: d.Device, MasterKey: d.Master, SignedDevice: d.Signed,
			DirectlyVerified: d.DirectVerified, OwnerCrossSigned: d.OwnerCrossSigned}
		if len(d.LegacyScopes) > 128 {
			return nil, errConfig
		}
		if len(d.LegacyScopes) > 0 {
			scopes := make(map[legacyDeviceScope]bool, len(d.LegacyScopes))
			for _, scope := range d.LegacyScopes {
				if !validLinkSelector(scope.Login, 256) || !validLinkAccount(scope.Ghost) || scope.Ghost == d.User || scopes[scope] {
					return nil, errConfig
				}
				scopes[scope] = true
			}
			p.deviceScopes[key] = scopes
		}
	}
	for _, link := range d.CallLinks {
		if !validLinkSelector(link.Login, 256) || !validLinkAccount(link.Bot) || !validLinkAccount(link.User) ||
			link.Bot == link.User || !validLinkSelector(link.Device, 255) ||
			p.devices[[2]string{link.User, link.Device}].User == "" || len(p.deviceScopes[[2]string{link.User, link.Device}]) != 0 || p.callLinks[link] {
			return nil, errConfig
		}
		p.callLinks[link] = true
	}
	scopedRoutes := make(map[[2]string]map[legacyDeviceScope]bool)
	for _, route := range d.Routes {
		key := route.exact()
		if route.Login == "" || !strings.HasPrefix(route.Room, "!") || !strings.HasPrefix(route.Slot, "m.call#") ||
			route.Ghost == "" || route.User == route.Ghost || route.Provider == "" || p.devices[[2]string{route.User, route.Device}].User == "" ||
			(route.Direction != "incoming" && route.Direction != "outgoing") {
			return nil, errConfig
		}
		if _, exists := p.routes[key]; exists {
			return nil, errConfig
		}
		if deviceScopes := p.deviceScopes[[2]string{route.User, route.Device}]; len(deviceScopes) != 0 {
			scope := legacyDeviceScope{Login: route.Login, Ghost: route.Ghost}
			if !deviceScopes[scope] {
				return nil, errConfig
			}
			index := [2]string{route.User, route.Device}
			if scopedRoutes[index] == nil {
				scopedRoutes[index] = make(map[legacyDeviceScope]bool)
			}
			scopedRoutes[index][scope] = true
		}
		p.routes[key] = key
		if route.Direction == "incoming" {
			withoutDevice := key
			withoutDevice.Device = ""
			if len(p.incoming[withoutDevice]) >= 8 {
				return nil, errConfig
			}
			p.incoming[withoutDevice] = append(p.incoming[withoutDevice], key.Device)
		}
	}
	for _, route := range d.OwnerRoutes {
		scope := route.exact()
		if !validOwnerRoute(route) || p.ownerRoutes[scope] != "" {
			return nil, errConfig
		}
		p.ownerRoutes[scope] = route.Master
	}
	for exact := range p.routes {
		scope := exact
		scope.Device = ""
		if master, ok := p.ownerRoutes[scope]; ok {
			device := p.devices[[2]string{exact.User, exact.Device}]
			if device.MasterKey != "" && device.MasterKey != master {
				return nil, errConfig
			}
		}
	}
	for dev, scopes := range p.deviceScopes {
		if !maps.Equal(scopedRoutes[dev], scopes) {
			return nil, errConfig
		}
	}
	for k, devices := range p.incoming {
		slices.Sort(devices)
		p.incoming[k] = devices
	}
	type publisherPortal struct{ login, room, slot, provider string }
	validPortals := make(map[publisherPortal]bool)
	nonPublisher := make(map[[5]string]bool)
	for _, route := range p.routes {
		if route.Group && route.Ghost == route.Bot && strings.HasSuffix(route.Provider, "@g.us") {
			validPortals[publisherPortal{route.Login, route.Room, route.Slot, route.Provider}] = true
			for _, user := range []string{route.Bot, route.User} {
				nonPublisher[[5]string{route.Login, route.Room, route.Slot, route.Provider, user}] = true
			}
		}
	}
	byGhost, byProvider := make(map[[5]string]string), make(map[[5]string]string)
	for _, entry := range d.GroupPublishers {
		value := entry.exact()
		canonical, ok := workeripc.CanonicalGroupProviderUser(value.ProviderUser)
		portal := publisherPortal{value.Login, value.Room, value.Slot, value.GroupJID}
		scope := [5]string{value.Login, value.Room, value.Slot, value.GroupJID, value.Ghost}
		provider := [5]string{value.Login, value.Room, value.Slot, value.GroupJID, value.ProviderUser}
		key := value
		key.MatrixDevice = ""
		if !ok || canonical != value.ProviderUser || !validPortals[portal] || nonPublisher[scope] ||
			!strings.HasPrefix(value.Ghost, "@") || len(value.Ghost) > 512 || p.devices[[2]string{value.Ghost, value.MatrixDevice}].User == "" ||
			len(p.deviceScopes[[2]string{value.Ghost, value.MatrixDevice}]) != 0 ||
			p.publishers[key].Ghost != "" || byGhost[scope] != "" || byProvider[provider] != "" {
			return nil, errConfig
		}
		p.publishers[key] = value
		byGhost[scope], byProvider[provider] = value.ProviderUser, value.Ghost
	}
	return p, nil
}

func (p *policyStore) authorizeGroupPublisher(ctx context.Context, want workeripc.GroupPublisherPrincipal) (workeripc.GroupPublisherApproval, error) {
	v := p.current.Load()
	if ctx == nil || ctx.Err() != nil || v == nil || want.MatrixDevice != "" {
		return workeripc.GroupPublisherApproval{}, errConfig
	}
	approved, ok := v.publishers[want]
	if !ok {
		return workeripc.GroupPublisherApproval{}, workeripc.ErrIndependentGroupUnavailable
	}
	return workeripc.GroupPublisherApproval{Principal: approved, Current: func() bool { return p.current.Load() == v }}, nil
}

type profileDevicePolicy struct {
	pins  *policyStore
	scope legacyDeviceScope
}

func (p profileDevicePolicy) ReadValidatedDevice(ctx context.Context, user, device string) (trust.ValidatedDevice, error) {
	if ctx == nil || ctx.Err() != nil || p.pins == nil {
		return trust.ValidatedDevice{}, trust.ErrUntrusted
	}
	v := p.pins.current.Load()
	if v == nil {
		return trust.ValidatedDevice{}, trust.ErrUntrusted
	}
	key := [2]string{user, device}
	d := v.devices[key]
	if d.User == "" || (len(v.deviceScopes[key]) != 0 && !v.deviceScopes[key][p.scope]) {
		return trust.ValidatedDevice{}, trust.ErrUntrusted
	}
	d.SignedDevice = append(json.RawMessage(nil), d.SignedDevice...)
	return d, nil
}

func (p *policyStore) ReadValidatedDevice(ctx context.Context, user, device string) (trust.ValidatedDevice, error) {
	return (profileDevicePolicy{pins: p}).ReadValidatedDevice(ctx, user, device)
}
func (p *policyStore) authorize(ctx context.Context, want workeripc.BridgeRoomRoute) (workeripc.GoBridgeRoomGrant, error) {
	v := p.current.Load()
	if ctx.Err() != nil || v == nil {
		return workeripc.GoBridgeRoomGrant{}, errConfig
	}
	r, ok := v.routes[want]
	if !ok && want.Direction == "outgoing" && !want.Group && want.Provider == "call-link" &&
		want.Ghost == want.Bot && validLinkSelector(want.Room, 512) && len(want.Room) > 1 &&
		strings.HasPrefix(want.Room, "!") && want.Slot == "m.call#room" &&
		v.callLinks[allowedCallLink{Login: want.Login, Bot: want.Bot, User: want.User, Device: want.Device}] {
		// The runtime still requires current exclusive joined_members,
		// the exact authenticated room event/join, and pinned device keys.
		r, ok = want, true
	}
	var options []string
	if !ok && want.Direction == "incoming" && want.Device == "" {
		options = slices.Clone(v.incoming[want])
		if len(options) != 0 {
			r = want
			r.Device = options[0]
			ok = true
		}
	}
	if !ok {
		return workeripc.GoBridgeRoomGrant{}, errConfig
	}
	current := func() bool { return p.current.Load() == v }
	// The locked profile retains the authority to remove the exact artifacts
	// it created after an administrator revokes permission for new media.
	return workeripc.GoBridgeRoomGrant{Route: r, IncomingDevices: options, Current: current, CleanupCurrent: func() bool { return true }}, nil
}
func (p *policyStore) watch(ctx context.Context, path string) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	var lastRevision uint64
	if present := p.current.Load(); present != nil {
		lastRevision = present.revision
	}
	var last *installedPolicy = p.current.Load()
	for {
		select {
		case <-ctx.Done():
			p.current.Store(nil)
			return
		case <-t.C:
		}
		v, e := readPolicy(path)
		if e != nil || v.revision < lastRevision {
			p.current.Store(nil)
			continue
		}
		if v.revision == lastRevision {
			// An invalid or replaced snapshot cannot restore the exact
			// old grant, even if an administrator rolls the file back.
			if p.current.Load() == nil || !equalPolicy(last, v) {
				p.current.Store(nil)
			}
			continue
		}
		last, lastRevision = v, v.revision
		p.current.Store(v)
	}
}

func equalPolicy(a, b *installedPolicy) bool {
	if a == nil || b == nil || len(a.routes) != len(b.routes) || !maps.Equal(a.ownerRoutes, b.ownerRoutes) || len(a.callLinks) != len(b.callLinks) || len(a.devices) != len(b.devices) || len(a.publishers) != len(b.publishers) || len(a.incoming) != len(b.incoming) {
		return false
	}
	for k, v := range a.routes {
		if b.routes[k] != v {
			return false
		}
	}
	for k := range a.callLinks {
		if !b.callLinks[k] {
			return false
		}
	}
	for k, v := range a.incoming {
		if !slices.Equal(b.incoming[k], v) {
			return false
		}
	}
	for k, v := range a.publishers {
		if b.publishers[k] != v {
			return false
		}
	}
	for k, v := range a.devices {
		w := b.devices[k]
		if !maps.Equal(a.deviceScopes[k], b.deviceScopes[k]) || v.User != w.User || v.Device != w.Device || v.MasterKey != w.MasterKey || v.DirectlyVerified != w.DirectlyVerified ||
			v.OwnerCrossSigned != w.OwnerCrossSigned || string(v.SignedDevice) != string(w.SignedDevice) {
			return false
		}
	}
	return true
}
