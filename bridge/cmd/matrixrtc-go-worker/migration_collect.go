//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"database/sql"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/migrationroute"
)

// collectLegacyRouteEvidence compares the explicitly selected exact routes
// against three independently read sources. No plan or policy may be written
// by the readers; if any selected route cannot be proved, nothing is returned.
func collectLegacyRouteEvidence(ctx context.Context, cfg config, reviewed issuePlan, bridgeID, bot string,
	namespace func(string) bool, ghostForID func(string) (string, bool), db *sql.DB,
	matrixState func(context.Context, string) ([]byte, error), query exactDeviceQuery,
	passphrase []byte, plan []allowedRoute) ([]migrationroute.BoundEvidence, []legacyTrustWitness, error) {
	return collectLegacyRouteEvidenceMode(ctx, cfg, reviewed, bridgeID, bot, namespace, ghostForID, db, matrixState, query, passphrase, plan, false)
}

func collectLegacyRouteEvidenceMode(ctx context.Context, cfg config, reviewed issuePlan, bridgeID, bot string,
	namespace func(string) bool, ghostForID func(string) (string, bool), db *sql.DB,
	matrixState func(context.Context, string) ([]byte, error), query exactDeviceQuery,
	passphrase []byte, plan []allowedRoute, ownerScopes bool) ([]migrationroute.BoundEvidence, []legacyTrustWitness, error) {
	if ctx == nil || ctx.Err() != nil || namespace == nil || ghostForID == nil || db == nil || matrixState == nil || query == nil ||
		!isLocalMatrixUser(bot, reviewed.MatrixServer) || len(plan) == 0 || len(plan) > 2048 || len(reviewed.Profiles) == 0 {
		return nil, nil, errConfig
	}
	wanted := map[[2]string]issueTarget{}
	for _, profile := range reviewed.Profiles {
		key := [2]string{profile.Login, profile.User}
		if _, seen := wanted[key]; seen {
			return nil, nil, errConfig
		}
		wanted[key] = profile
	}
	seen := map[allowedRoute]bool{}
	covered := map[[2]string]bool{}
	var result []migrationroute.BoundEvidence
	var witnesses []legacyTrustWitness
	for _, route := range plan {
		targetKey := [2]string{route.Login, route.Ghost}
		target, found := wanted[targetKey]
		prepared, ok := migrationProfile(cfg, route.Login, route.Ghost)
		if !found || !ok || prepared.InitialOnly || prepared.FallbackDevice != target.FallbackDevice || route.Bot != bot ||
			seen[route] || !isLocalMatrixUser(route.User, reviewed.MatrixServer) || ctx.Err() != nil {
			return nil, nil, errConfig
		}
		seen[route] = true
		want := migrationroute.Candidate{
			Selector: migrationroute.Selector{BridgeID: bridgeID, Room: route.Room, Login: route.Login, Caller: route.User, Direction: route.Direction},
			Peer:     route.Provider, Bot: route.Bot, Ghost: route.Ghost, GhostDevice: target.FallbackDevice, Slot: route.Slot, Device: route.Device, Group: route.Group,
		}
		bridge, e := migrationroute.ReadBridgeEvidence(ctx, db, want.Selector)
		if e != nil {
			return nil, nil, errConfig
		}
		raw, e := matrixState(ctx, route.Room)
		if e != nil {
			return nil, nil, errConfig
		}
		room, e := classifyPortalForOwner(raw, route.Room, bot, reviewed.MatrixServer, namespace, false, route.User)
		if e != nil || room.Kind == "" {
			return nil, nil, errConfig
		}
		observation := migrationroute.RoomEvidence{Room: room.Room, Peer: room.peer, Bot: bot, Caller: route.User, Slot: "m.call#room",
			Group: room.Kind == "group", DMGhosts: room.Ghosts}
		pin, witness, e := readScopedLegacyTrust(ctx, cfg.StateDir, reviewed.NativeState, target, route.User, route.Device, passphrase)
		if e != nil {
			return nil, nil, errConfig
		}
		fresh, e := query(ctx, map[string]string{route.User: route.Device})
		if e != nil {
			return nil, nil, errConfig
		}
		bound, e := migrationroute.BindExact(ctx, want, bridge, observation, pin, ghostForID, fresh)
		if e != nil {
			return nil, nil, errConfig
		}
		result = append(result, bound)
		witnesses = append(witnesses, witness)
		covered[targetKey] = true
	}
	if (!ownerScopes && len(covered) != len(wanted)) || ctx.Err() != nil {
		return nil, nil, errConfig
	}
	return result, witnesses, nil
}
