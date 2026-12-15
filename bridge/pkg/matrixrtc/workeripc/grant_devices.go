//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"bytes"
	"context"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

type grantDeviceStore struct {
	user    string
	current func() bool
	records map[string]trust.ValidatedDevice
}

func (s grantDeviceStore) ReadValidatedDevice(ctx context.Context, user, device string) (trust.ValidatedDevice, error) {
	if ctx == nil || ctx.Err() != nil || user != s.user || !s.current() {
		return trust.ValidatedDevice{}, trust.ErrUntrusted
	}
	record, ok := s.records[device]
	if !ok {
		return trust.ValidatedDevice{}, trust.ErrUntrusted
	}
	record.SignedDevice = bytes.Clone(record.SignedDevice)
	if !s.current() {
		return trust.ValidatedDevice{}, trust.ErrUntrusted
	}
	return record, nil
}

func deviceStoreForGrant(fallback trust.Store, want BridgeRoomRoute, grant GoBridgeRoomGrant, audience []string) (trust.Store, error) {
	if !grant.matches(want) || len(audience) < 1 || len(audience) > 8 {
		return nil, ErrGoProfileRuntime
	}
	if len(grant.BoundDevices) == 0 {
		if fallback == nil {
			return nil, ErrGoProfileRuntime
		}
		return fallback, nil
	}
	if len(grant.BoundDevices) != len(audience) {
		return nil, ErrGoProfileRuntime
	}
	exact := make(map[string]bool, len(audience))
	for _, device := range audience {
		if device == "" || device == "*" || len(device) > 255 || exact[device] {
			return nil, ErrGoProfileRuntime
		}
		exact[device] = true
	}
	s := grantDeviceStore{user: want.User, current: grant.Current, records: make(map[string]trust.ValidatedDevice, len(audience))}
	for _, record := range grant.BoundDevices {
		if record.User != want.User || !exact[record.Device] || len(record.SignedDevice) == 0 ||
			len(record.SignedDevice) > 16<<10 || (!record.OwnerCrossSigned && !record.DirectlyVerified) {
			return nil, ErrGoProfileRuntime
		}
		delete(exact, record.Device)
		record.SignedDevice = bytes.Clone(record.SignedDevice)
		s.records[record.Device] = record
	}
	if !s.current() {
		return nil, ErrGoProfileRuntime
	}
	return s, nil
}
