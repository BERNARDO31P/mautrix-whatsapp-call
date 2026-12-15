package migrationroute

import (
	"context"
	"slices"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

// RoomEvidence must come from the current bot-visible encrypted Matrix
// room state, not from the requester's copy of the bridge metadata.
type RoomEvidence struct {
	Room, Peer, Bot, Caller, Slot string
	Group                         bool
	DMGhosts                      []string
}

// GhostPin must come from the named legacy ghost store and device, as
// independently verified against that store's readiness/account identity.
type GhostPin struct {
	Ghost, GhostDevice string
	Pin                trust.LegacyPin
}

type Candidate struct {
	Selector
	Peer, Bot, Ghost, GhostDevice, Slot, Device string
	Group                                       bool
}

type BoundEvidence struct {
	candidate   Candidate
	deviceTrust trust.ValidatedDevice
}

func (b BoundEvidence) Values() (Candidate, trust.ValidatedDevice) {
	record := b.deviceTrust
	record.SignedDevice = slices.Clone(record.SignedDevice)
	return b.candidate, record
}

// ValidatePortalBinding compares the independently observed connector login and
// Matrix portal before a device is selected. It is not an admission grant and
// does not check caller key trust, power levels or active call membership.
// A different account, login, portal or peer can never inherit this binding.
func ValidatePortalBinding(ctx context.Context, want Candidate, bridge BridgeEvidence, room RoomEvidence, ghostForID func(string) (string, bool)) error {
	if ctx == nil || ctx.Err() != nil ||
		bridge.Selector != want.Selector || !directionOK(want.Direction) ||
		!hasServer(want.Room, '!') || !hasServer(want.Caller, '@') || !hasServer(want.Bot, '@') ||
		!hasServer(want.Ghost, '@') || !clean(want.Login, 256) ||
		want.Slot != "m.call#room" || room.Slot != want.Slot ||
		room.Room != want.Room || room.Caller != want.Caller || room.Bot != want.Bot ||
		bridge.Peer != want.Peer || room.Peer != want.Peer || bridge.Group != want.Group || room.Group != want.Group ||
		want.Caller == want.Ghost || want.Caller == want.Bot {
		return ErrRouteEvidence
	}
	group, valid := kind(want.Peer)
	if !valid || group != want.Group {
		return ErrRouteEvidence
	}
	if want.Group {
		if want.Ghost != want.Bot {
			return ErrRouteEvidence
		}
	} else {
		if ghostForID == nil || bridge.OtherUser == "" || want.Ghost == want.Bot ||
			len(room.DMGhosts) != 1 || !slices.Contains(room.DMGhosts, want.Ghost) {
			return ErrRouteEvidence
		}
		if ghost, ok := ghostForID(bridge.OtherUser); !ok || ghost != want.Ghost {
			return ErrRouteEvidence
		}
	}
	return nil
}

// BindExact verifies the exact independently collected portal and verified
// legacy device against the current public keys. It cannot adopt a new pin.
func BindExact(ctx context.Context, want Candidate, bridge BridgeEvidence, room RoomEvidence, saved GhostPin, ghostForID func(string) (string, bool), fresh []byte) (BoundEvidence, error) {
	if ValidatePortalBinding(ctx, want, bridge, room, ghostForID) != nil ||
		!clean(want.Device, 255) || !clean(want.GhostDevice, 255) ||
		saved.Ghost != want.Ghost || saved.GhostDevice != want.GhostDevice || saved.Pin.User != want.Caller || saved.Pin.Device != want.Device {
		return BoundEvidence{}, ErrRouteEvidence
	}
	device, _, err := trust.VerifyLegacyPin(saved.Pin, fresh)
	if err != nil || ctx.Err() != nil {
		return BoundEvidence{}, ErrRouteEvidence
	}
	return BoundEvidence{candidate: want, deviceTrust: device}, nil
}
