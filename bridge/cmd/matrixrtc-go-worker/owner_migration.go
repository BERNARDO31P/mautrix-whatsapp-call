//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/migrationroute"
)

// checkedLegacyPortal is collected from current encrypted room state,
// current call-event permissions, and the existing connector's DB. It is not
// an input JSON shape and must only be constructed after those checks.
// Account trust is supplied independently by a verified old device witness.
type checkedLegacyPortal struct {
	binding    migrationroute.Candidate
	database   migrationroute.BridgeEvidence
	room       migrationroute.RoomEvidence
	ghostForID func(string) (string, bool)
}

// Re-read room state and the exact connector claim immediately before making
// the owner policy. A saved discovery result or plan is an input, not evidence.
func collectLegacyOwnerPortals(ctx context.Context, c config, plan []allowedRoute, bridgeID, bot string,
	namespace func(string) bool, ghostForID func(string) (string, bool), db *sql.DB,
	state func(context.Context, string) ([]byte, error)) ([]checkedLegacyPortal, error) {
	if ctx == nil || ctx.Err() != nil || db == nil || state == nil || namespace == nil ||
		ghostForID == nil || len(plan) == 0 || len(plan) > 2048 {
		return nil, errConfig
	}
	seen := map[allowedRoute]bool{}
	var result []checkedLegacyPortal
	for _, route := range plan {
		profile, found := migrationProfile(c, route.Login, route.Ghost)
		if ctx.Err() != nil || seen[route] || !found || profile.InitialOnly || profile.FallbackDevice == "" ||
			route.Device != "" || route.Bot != bot || route.Slot != "m.call#room" || !isLocalMatrixUser(route.User, c.ServerName) {
			return nil, errConfig
		}
		seen[route] = true
		want := migrationroute.Candidate{Selector: migrationroute.Selector{BridgeID: bridgeID, Room: route.Room, Login: route.Login,
			Caller: route.User, Direction: route.Direction}, Peer: route.Provider, Bot: route.Bot, Ghost: route.Ghost,
			GhostDevice: profile.FallbackDevice, Slot: route.Slot, Group: route.Group}
		liveDB, e := migrationroute.ReadBridgeEvidence(ctx, db, want.Selector)
		if e != nil {
			return nil, errConfig
		}
		raw, e := state(ctx, route.Room)
		if e != nil {
			return nil, errConfig
		}
		observed, e := classifyPortalForOwner(raw, route.Room, bot, c.ServerName, namespace, false, route.User)
		if e != nil || observed.Kind == "" {
			return nil, errConfig
		}
		humans, levels, e := roomInventoryRights(raw, bot, c.ServerName, namespace)
		if e != nil || !slices.Contains(humans, route.User) || !allowsLegacyPortalDirection(levels, route.User, route.Direction) {
			return nil, errConfig
		}
		room := migrationroute.RoomEvidence{Room: observed.Room, Peer: observed.peer, Bot: bot, Caller: route.User,
			Slot: "m.call#room", Group: observed.Kind == "group", DMGhosts: observed.Ghosts}
		if migrationroute.ValidatePortalBinding(ctx, want, liveDB, room, ghostForID) != nil {
			return nil, errConfig
		}
		result = append(result, checkedLegacyPortal{binding: want, database: liveDB, room: room, ghostForID: ghostForID})
	}
	return result, nil
}

func compileLegacyOwnerRoutes(ctx context.Context, cfg config, base []byte,
	proofs []migrationroute.BoundEvidence, candidates []checkedLegacyPortal) ([]byte, error) {
	if ctx == nil || ctx.Err() != nil || len(proofs) == 0 || len(candidates) == 0 || len(candidates) > 2048 {
		return nil, errConfig
	}
	// Only a caller key which actually validated against a current key
	// query and an original, scoped native witness can seed this list.
	anchors := make(map[string]string)
	for _, proof := range proofs {
		want, pin := proof.Values()
		if want.Caller != pin.User || pin.User == "" || !pin.OwnerCrossSigned || pin.MasterKey == "" {
			continue
		}
		if original, seen := anchors[pin.User]; seen && original != pin.MasterKey {
			return nil, errConfig
		}
		anchors[pin.User] = pin.MasterKey
	}
	var doc policyDocument
	if json.Unmarshal(base, &doc) != nil || len(doc.OwnerRoutes) != 0 {
		return nil, errConfig
	}
	for _, check := range candidates {
		want := check.binding
		if migrationroute.ValidatePortalBinding(ctx, want, check.database, check.room, check.ghostForID) != nil {
			return nil, errConfig
		}
		d, found := migrationProfile(cfg, want.Login, want.Ghost)
		if !found || d.InitialOnly || d.FallbackDevice != want.GhostDevice {
			return nil, errConfig
		}
		entry := installedOwnerRoute{allowedRoute: allowedRoute{Login: want.Login, Ghost: want.Ghost, Room: want.Room, Slot: want.Slot,
			User: want.Caller, Bot: want.Bot, Provider: want.Peer, Group: want.Group, Direction: want.Direction},
			Master: anchors[want.Caller]}
		if !validOwnerRoute(entry) {
			return nil, errConfig
		}
		doc.OwnerRoutes = append(doc.OwnerRoutes, entry)
	}
	slices.SortFunc(doc.OwnerRoutes, func(a, b installedOwnerRoute) int {
		key := func(x installedOwnerRoute) string {
			return strings.Join([]string{x.Login, x.Room, x.Ghost, x.User, x.Bot, x.Provider, x.Direction}, "\x00")
		}
		return strings.Compare(key(a), key(b))
	})
	raw, e := json.Marshal(doc)
	if e != nil || ctx.Err() != nil {
		return nil, errConfig
	}
	parsed, e := parseInstalledPolicy(raw)
	if e != nil {
		return nil, e
	}
	if _, e = prospectiveEnabledConfig(cfg, parsed); e != nil {
		return nil, e
	}
	return raw, nil
}
