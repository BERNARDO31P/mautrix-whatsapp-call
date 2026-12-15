//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"encoding/json"
	"sort"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/migrationroute"
)

// compileMigratedRoutePolicy accepts only independently joined evidence and
// emits exact routes, never a call-link wildcard or a group publisher inferred
// from the caller's trust. One conflict or uncovered prepared profile fails
// the batch rather than switching a subset of the old installation.
func compileMigratedRoutePolicy(c config, revision uint64, evidence []migrationroute.BoundEvidence) ([]byte, error) {
	if revision == 0 || len(evidence) == 0 || len(evidence) > 2048 {
		return nil, errConfig
	}
	doc := policyDocument{Revision: revision}
	pins := make(map[[2]string]*trustEntry)
	for _, validated := range evidence {
		candidate, device := validated.Values()
		profile, ok := migrationProfile(c, candidate.Login, candidate.Ghost)
		if !ok || profile.InitialOnly || profile.FallbackDevice != candidate.GhostDevice ||
			candidate.Caller != device.User || candidate.Device != device.Device || len(device.SignedDevice) == 0 ||
			(!device.DirectlyVerified && !device.OwnerCrossSigned) {
			return nil, errConfig
		}
		scope := legacyDeviceScope{Login: candidate.Login, Ghost: candidate.Ghost}
		index := [2]string{device.User, device.Device}
		pin := pins[index]
		if pin == nil {
			pin = &trustEntry{User: device.User, Device: device.Device, Master: device.MasterKey, Signed: device.SignedDevice,
				DirectVerified: device.DirectlyVerified, OwnerCrossSigned: device.OwnerCrossSigned}
			pins[index] = pin
		} else if pin.Master != device.MasterKey || pin.DirectVerified != device.DirectlyVerified ||
			pin.OwnerCrossSigned != device.OwnerCrossSigned || !bytes.Equal(pin.Signed, device.SignedDevice) {
			// No union of distinct decisions, even when both stores name
			// the same Matrix user/device tuple.
			return nil, errConfig
		}
		seen := false
		for _, p := range pin.LegacyScopes {
			if p == scope {
				seen = true
				break
			}
		}
		if !seen {
			pin.LegacyScopes = append(pin.LegacyScopes, scope)
		}
		doc.Routes = append(doc.Routes, allowedRoute{Login: candidate.Login, Ghost: candidate.Ghost, Room: candidate.Room,
			Slot: candidate.Slot, User: candidate.Caller, Device: candidate.Device, Bot: candidate.Bot, Provider: candidate.Peer,
			Group: candidate.Group, Direction: candidate.Direction})
	}
	for _, pin := range pins {
		sort.Slice(pin.LegacyScopes, func(i, j int) bool {
			a, b := pin.LegacyScopes[i], pin.LegacyScopes[j]
			if a.Login == b.Login {
				return a.Ghost < b.Ghost
			}
			return a.Login < b.Login
		})
		doc.Devices = append(doc.Devices, *pin)
	}
	sort.Slice(doc.Devices, func(i, j int) bool {
		a, b := doc.Devices[i], doc.Devices[j]
		if a.User == b.User {
			return a.Device < b.Device
		}
		return a.User < b.User
	})
	sort.Slice(doc.Routes, func(i, j int) bool {
		a, b := doc.Routes[i], doc.Routes[j]
		x := [10]string{a.Login, a.Ghost, a.Room, a.Slot, a.User, a.Device, a.Bot, a.Provider, a.Direction}
		y := [10]string{b.Login, b.Ghost, b.Room, b.Slot, b.User, b.Device, b.Bot, b.Provider, b.Direction}
		for k := range x {
			if x[k] != y[k] {
				return x[k] < y[k]
			}
		}
		return !a.Group && b.Group
	})
	raw, e := json.Marshal(doc)
	if e != nil {
		return nil, e
	}
	model, e := parseInstalledPolicy(raw)
	if e != nil {
		return nil, e
	}
	if _, e = prospectiveEnabledConfig(c, model); e != nil {
		return nil, e
	}
	return raw, nil
}
