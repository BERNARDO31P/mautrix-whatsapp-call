//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"encoding/base64"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
)

// A migrated owner route is an exact independently established portal binding
// and pinned Matrix caller root. It is deliberately separate from old exact
// device entries and has no wildcard room, account, peer, link, or caller.
type installedOwnerRoute struct {
	allowedRoute
	Master string `json:"approved_master_key"`
}

func validOwnerRoute(route installedOwnerRoute) bool {
	pin, e := base64.RawStdEncoding.Strict().DecodeString(route.Master)
	if e != nil || len(pin) != 32 || route.Device != "" ||
		!validLinkSelector(route.Login, 256) || !validLinkAccount(route.Ghost) ||
		!validLinkAccount(route.User) || !validLinkAccount(route.Bot) ||
		!strings.HasPrefix(route.Room, "!") || len(route.Room) <= 1 || !validLinkSelector(route.Room, 512) ||
		route.Slot != "m.call#room" || route.User == route.Ghost || route.User == route.Bot ||
		(route.Direction != "incoming" && route.Direction != "outgoing") {
		return false
	}
	local, domain, found := strings.Cut(route.Provider, "@")
	if !found || len(local) == 0 || len(local) > 80 || strings.IndexFunc(local, func(r rune) bool {
		return (r < '0' || r > '9') && r != '-'
	}) >= 0 {
		return false
	}
	if route.Group {
		return route.Bot == route.Ghost && domain == "g.us"
	}
	return route.Bot != route.Ghost && !strings.Contains(local, "-") && (domain == "lid" || domain == "s.whatsapp.net")
}

// authorizeProfileRoute selects a host-approved exact route before any key
// query. Returned records are per-call and do not mutate the profile-wide
// trust cache. Policy reload invalidates both media and every in-flight query.
func (p *policyStore) authorizeProfileRoute(ctx context.Context, want workeripc.BridgeRoomRoute, query trust.Query) (workeripc.GoBridgeRoomGrant, error) {
	v := p.current.Load()
	if ctx == nil || ctx.Err() != nil || v == nil {
		return workeripc.GoBridgeRoomGrant{}, errConfig
	}
	scope := want
	scope.Device = ""
	root, exists := v.ownerRoutes[scope]
	if !exists {
		return p.authorize(ctx, want)
	}
	current := func() bool { return p.current.Load() == v }
	keep := make(map[string]trust.ValidatedDevice)
	// Preserve existing exact direct pins where possible. A pin from an
	// unrelated scope may not be imported into this grant.
	for _, d := range v.incoming[scope] {
		record := v.devices[[2]string{scope.User, d}]
		if record.User == scope.User && record.Device == d {
			keep[d] = record
		}
	}
	if _, exact := v.routes[want]; exact && want.Device != "" {
		record := v.devices[[2]string{scope.User, want.Device}]
		if record.User == scope.User && record.Device == want.Device {
			keep[want.Device] = record
		}
	}
	return workeripc.ResolveOwnerRoute(ctx, want, workeripc.OwnerRouteBinding{
		Route: scope, PinnedMaster: root, Retained: keep, Current: current, CleanupCurrent: func() bool { return true },
	}, query)
}
