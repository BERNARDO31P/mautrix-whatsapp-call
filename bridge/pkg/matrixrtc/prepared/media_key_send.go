package prepared

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var ErrStaleKeyDelivery = errors.New("MatrixRTC key delivery no longer matches the prepared device and participation")

type MediaKeyDelivery struct {
	Local, Remote mediakey.Binding
	Index         int
	Material      []byte
	Change        mediakey.LocalChange
	Device        admission.DeviceProof
	StableKeyType bool
	Current       func() bool
}

// SendPreparedMediaKey encrypts to the exact independently verified device.
// It uses scoped Olm encryption and commits the ratchet before any send.
// The call owner must acknowledge distribution only after every required
// current delivery succeeds; this function never selects the new frame key.
func SendPreparedMediaKey(ctx context.Context, machine *crypto.OlmMachine, auth *focus.Authorization, lease Lease, own Pin, scope *mediakey.Scope, request MediaKeyDelivery) error {
	local, remote, proof := request.Local, request.Remote, request.Device
	live := func() bool {
		return ctx.Err() == nil && lease != nil && lease.Live() && request.Current != nil && request.Current() &&
			scope != nil && scope.PeerCurrent(remote) && scope.PendingDelivery(request.Change)
	}
	if machine == nil || machine.CryptoStore == nil || machine.Client == nil || auth == nil || !live() ||
		local.User != own.User || local.Device != own.Device || local.Room != remote.Room || local.Slot != remote.Slot || local.Format != remote.Format ||
		!scope.IsLocal(local) ||
		string(machine.Client.UserID) != own.User || string(machine.Client.DeviceID) != own.Device ||
		!proof.Confirmed || proof.User != remote.User || proof.Device != remote.Device ||
		!scope.PendingMaterial(request.Change, request.Index, request.Material) {
		return ErrStaleKeyDelivery
	}
	eventType := "io.element.call.encryption_keys"
	key := map[string]any{"index": request.Index, "key": base64.RawStdEncoding.EncodeToString(request.Material)}
	raw := map[string]any{"room_id": local.Room}
	if local.Format == membership.MSC {
		if request.StableKeyType {
			eventType = "m.rtc.encryption_key"
		}
		raw["member_id"], raw["media_key"] = local.Member, key
	} else if local.Format == membership.RoomState {
		if local.Member != mediakey.IdentityLegacy(local.User, local.Device) {
			return ErrStaleKeyDelivery
		}
		call := strings.TrimPrefix(local.Slot, "m.call#")
		if call == "room" || call == "ROOM" {
			call = ""
		}
		raw["keys"], raw["member"] = []map[string]any{key}, map[string]string{"id": local.Member}
		raw["session"] = map[string]string{"application": "m.call", "call_id": call, "scope": "m.room"}
		raw["sent_ts"] = time.Now().UnixMilli()
	} else {
		return ErrStaleKeyDelivery
	}
	return sendExactOlm(ctx, machine, auth, proof, event.NewEventType(eventType), event.Content{Raw: raw}, live)
}

func sendExactOlm(ctx context.Context, machine *crypto.OlmMachine, auth *focus.Authorization, proof admission.DeviceProof, kind event.Type, content event.Content, live func() bool) error {
	if !live() || !proof.Confirmed || proof.User == "" || proof.Device == "" || proof.Device == "*" {
		return ErrStaleKeyDelivery
	}
	if !auth.OwnsSDKClient(machine.Client.Client) {
		return ErrStaleKeyDelivery
	}
	user, device := id.UserID(proof.User), id.DeviceID(proof.Device)
	readDevice := func() (*id.Device, error) {
		d, err := machine.CryptoStore.GetDevice(ctx, user, device)
		if err != nil || d == nil || d.UserID != user || d.DeviceID != device || d.Deleted ||
			d.Trust == id.TrustStateBlacklisted || !wireKey(d.SigningKey.String(), proof.SigningKey) ||
			!wireKey(d.IdentityKey.String(), proof.IdentityKey) {
			return nil, ErrStaleKeyDelivery
		}
		return d, nil
	}
	unlock, err := enterOlmDelivery(ctx, machine.Client.UserID, machine.Client.DeviceID, user, device)
	if err != nil {
		return err
	}
	defer unlock()
	expected, err := readDevice()
	if err != nil {
		return err
	}
	if err = ensureScopedOlmSession(ctx, machine, auth, expected, readDevice, live); err != nil {
		return err
	}
	if !live() {
		return ErrStaleKeyDelivery
	}
	encoded, err := encodeScopedOlm(ctx, machine, expected, kind, content, live)
	if err != nil {
		return err
	}
	if _, err = readDevice(); err != nil || !live() {
		return ErrStaleKeyDelivery
	}
	txn, err := NewStickyMemberID()
	if err != nil {
		return err
	}
	return auth.SendScopedOlm(ctx, proof.User, proof.Device, expected.IdentityKey.String(), txn, encoded, live)
}
