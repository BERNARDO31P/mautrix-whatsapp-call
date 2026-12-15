package trust

import (
	"bytes"
	"slices"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

// OwnerSignedDevices returns the current independently anchored device audience
// for one already authorized caller. The caller and master must come from the
// host trust policy, not the query. This does not grant access to a room or
// authorize an account, remember a pin, or replace a directly verified device.
func OwnerSignedDevices(response []byte, user, pinnedMaster string, limit int) ([]ValidatedDevice, error) {
	if _, ok := publicKey(pinnedMaster); !ok || user == "" || limit < 1 || limit > 64 ||
		len(response) == 0 || len(response) > 512<<10 {
		return nil, ErrUntrusted
	}
	var fresh queryResponse
	if strictjson.Decode(response, &fresh, false) != nil || len(fresh.Failures) != 0 {
		return nil, ErrUntrusted
	}
	devices := fresh.Devices[user]
	if len(devices) == 0 || len(devices) > 128 {
		return nil, ErrUntrusted
	}
	var result []ValidatedDevice
	for device, signed := range devices {
		if device == "" || device == "*" || len(device) > 255 || len(signed) == 0 || len(signed) > 16<<10 {
			continue
		}
		record := ValidatedDevice{User: user, Device: device, SignedDevice: signed, MasterKey: pinnedMaster, OwnerCrossSigned: true}
		if _, err := checkDevice(record, fresh); err != nil {
			continue
		}
		if len(result) >= limit {
			// Refusing a too-large audience is safer than silently treating
			// an arbitrary subset as the full verified incoming audience.
			return nil, ErrUntrusted
		}
		record.SignedDevice = bytes.Clone(signed)
		result = append(result, record)
	}
	if len(result) == 0 {
		return nil, ErrUntrusted
	}
	slices.SortFunc(result, func(a, b ValidatedDevice) int {
		if a.Device < b.Device {
			return -1
		}
		if a.Device > b.Device {
			return 1
		}
		return 0
	})
	return result, nil
}
