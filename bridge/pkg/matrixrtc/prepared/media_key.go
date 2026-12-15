package prepared

import (
	"context"
	"errors"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var ErrOlmMediaKey = errors.New("untrusted or obsolete MatrixRTC Olm media key")

type KeyReceipt struct {
	// Issued by the owning call's local ingress, before asynchronous processing.
	Sequence uint64
	Binding  mediakey.Binding
	Device   admission.DeviceProof
}

// ImportOlmMediaKey is called on the result from the account's sole Olm sync
// processor; never decrypt an already-processed to-device message again.
// current must be a nonblocking local check of this exact bound call epoch.
// It must not call into the key scope while the scope serializes installation.
func ImportOlmMediaKey(ctx context.Context, lease Lease, own Pin, scope *mediakey.Scope, received KeyReceipt, decrypted *crypto.DecryptedOlmEvent, current func() bool) (bool, error) {
	active := func() bool { return lease != nil && lease.Live() && current != nil && ctx.Err() == nil && current() }
	if scope == nil || !active() || decrypted == nil || decrypted.Source == nil || decrypted.SenderDevice == nil ||
		decrypted.Source.Type.Type != event.ToDeviceEncrypted.Type || decrypted.Source.Type.Class != event.ToDeviceEventType ||
		decrypted.Type.Class != event.ToDeviceEventType || decrypted.Recipient != id.UserID(own.User) ||
		!wireKey(decrypted.RecipientKeys.Ed25519.String(), own.Signing) {
		return false, ErrOlmMediaKey
	}
	dev := decrypted.SenderDevice
	b, p := received.Binding, received.Device
	if !p.Confirmed || p.User != b.User || p.Device != b.Device || decrypted.Source.Sender != decrypted.Sender ||
		dev.UserID != decrypted.Sender || string(dev.UserID) != p.User || string(dev.DeviceID) != p.Device || dev.Deleted ||
		dev.Trust == id.TrustStateBlacklisted || decrypted.Keys.Ed25519 != dev.SigningKey || decrypted.SenderKey != dev.IdentityKey ||
		!wireKey(dev.SigningKey.String(), p.SigningKey) || !wireKey(dev.IdentityKey.String(), p.IdentityKey) {
		return false, ErrOlmMediaKey
	}
	key, err := mediakey.DecodeInbound(b, mediakey.Receipt{Type: decrypted.Type.Type, Sender: p.User, Device: p.Device,
		Encrypted: true, Confirmed: true, JoinEpoch: b.JoinEpoch, Sequence: received.Sequence,
	}, decrypted.Content.VeryRaw)
	if err != nil {
		return false, errors.Join(ErrOlmMediaKey, err)
	}
	return scope.InstallInboundIfCurrent(key, active)
}
