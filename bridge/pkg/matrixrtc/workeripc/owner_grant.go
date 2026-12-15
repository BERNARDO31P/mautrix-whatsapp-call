//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"slices"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

// OwnerRouteBinding must be supplied by host policy after independently
// binding the room, login, provider peer, ghost and Matrix caller. It does not
// authorize call links or independent group publishers. The master is pinned
// to the caller by the host, never read from a wire request or learned from a
// first key query. Route.Device is intentionally empty in the binding, but
// every grant produced below contains a bounded set of exact devices.
type OwnerRouteBinding struct {
	Route          BridgeRoomRoute
	PinnedMaster   string
	Retained       map[string]trust.ValidatedDevice
	Current        func() bool
	CleanupCurrent func() bool
}

func ResolveOwnerRoute(ctx context.Context, want BridgeRoomRoute, binding OwnerRouteBinding, query trust.Query) (GoBridgeRoomGrant, error) {
	var none GoBridgeRoomGrant
	scope := want
	scope.Device = ""
	if ctx == nil || ctx.Err() != nil || query == nil || binding.Route != scope ||
		scope.Login == "" || scope.Ghost == "" || scope.Room == "" || scope.Slot != "m.call#room" ||
		scope.Provider == "" || scope.Provider == "call-link" || scope.Bot == "" ||
		scope.User == "" || scope.User == scope.Bot || scope.User == scope.Ghost ||
		(scope.Direction != "incoming" && scope.Direction != "outgoing") ||
		(scope.Group && scope.Ghost != scope.Bot) || (!scope.Group && scope.Ghost == scope.Bot) ||
		(scope.Direction == "outgoing" && want.Device == "") || want.Device == "*" ||
		binding.Current == nil || !binding.Current() || binding.CleanupCurrent == nil || !binding.CleanupCurrent() {
		return none, ErrGoProfileRuntime
	}
	fresh, err := query.QueryDeviceKeys(ctx, scope.User)
	if err != nil || ctx.Err() != nil || !binding.Current() {
		return none, ErrGoProfileRuntime
	}
	var records []trust.ValidatedDevice
	if want.Device != "" {
		// A direct device proof always takes precedence over new owner
		// signatures. A changed known device cannot take the other path.
		if old, found := binding.Retained[want.Device]; found {
			if old.User != scope.User || old.Device != want.Device {
				return none, ErrGoProfileRuntime
			}
			if _, err = trust.Check(old, fresh); err != nil {
				return none, ErrGoProfileRuntime
			}
			records = append(records, old)
		} else {
			device, _, e := trust.RecordOwnerSignedWithPinnedMaster(fresh, scope.User, want.Device, binding.PinnedMaster)
			if e != nil {
				return none, ErrGoProfileRuntime
			}
			records = append(records, device)
		}
	} else {
		ownerSigned, err := trust.OwnerSignedDevices(fresh, scope.User, binding.PinnedMaster, 8)
		if err != nil {
			// A call-time owner-root grant is not a fallback around an
			// incomplete response or an oversized new device audience.
			// Existing exact-device grants remain a separate policy path.
			return none, ErrGoProfileRuntime
		}
		seen := make(map[string]bool, len(binding.Retained))
		for id, saved := range binding.Retained {
			if saved.User != scope.User || saved.Device != id {
				return none, ErrGoProfileRuntime
			}
			seen[id] = true
			if _, err := trust.Check(saved, fresh); err == nil {
				records = append(records, saved)
			}
		}
		for _, record := range ownerSigned {
			if !seen[record.Device] {
				records = append(records, record)
			}
		}
	}
	if len(records) == 0 || len(records) > 8 || ctx.Err() != nil || !binding.Current() {
		return none, ErrGoProfileRuntime
	}
	ids := make([]string, len(records))
	for i, record := range records {
		ids[i] = record.Device
	}
	slices.Sort(ids)
	result := GoBridgeRoomGrant{Route: want, BoundDevices: records, Current: binding.Current, CleanupCurrent: binding.CleanupCurrent}
	if want.Device == "" {
		result.Route.Device = ids[0]
		result.IncomingDevices = ids
	}
	if !result.matches(want) {
		return none, ErrGoProfileRuntime
	}
	return result, nil
}
