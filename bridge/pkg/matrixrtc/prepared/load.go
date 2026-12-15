// Package prepared loads only an already enrolled Go Olm identity. It
// deliberately cannot import a Rust crypto database or enroll a new device.
package prepared

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var ErrNotPrepared = errors.New("Go MatrixRTC device is not prepared for this verified store")

// Pin is an independently validated local record written by the dedicated
// provisioner. Production still needs to bind the marker to the opened store
// and its current ownership lease before building a Pin.
type Pin struct {
	User, Device              string
	Signing, Identity, Master [32]byte
}

type Lease interface{ Live() bool }

type checkedStore struct {
	crypto.Store
	pin   Pin
	lease Lease
}

func sameAccount(a *crypto.OlmAccount, p Pin) bool {
	if a == nil || a.Internal == nil || !a.Shared {
		return false
	}
	signing, identity, err := a.Internal.IdentityKeys()
	if err != nil {
		return false
	}
	return signing.String() == base64.RawStdEncoding.EncodeToString(p.Signing[:]) &&
		identity.String() == base64.RawStdEncoding.EncodeToString(p.Identity[:])
}

// Override GetAccount before calling OlmMachine.Load: its normal behavior is
// to create a new Olm account for an empty store. That is never allowed on
// the prepared RTC worker's runtime path.
func (s checkedStore) GetAccount(ctx context.Context) (*crypto.OlmAccount, error) {
	if !s.lease.Live() {
		return nil, ErrNotPrepared
	}
	account, err := s.Store.GetAccount(ctx)
	if err != nil {
		return nil, err
	}
	if !s.lease.Live() || !sameAccount(account, s.pin) {
		return nil, ErrNotPrepared
	}
	return account, nil
}

type localDeviceDocument interface{ localDeviceDocument() json.RawMessage }

func (s checkedStore) localDeviceDocument() json.RawMessage {
	if d, ok := s.Store.(localDeviceDocument); ok {
		return d.localDeviceDocument()
	}
	return nil
}

func (s checkedStore) PutAccount(ctx context.Context, account *crypto.OlmAccount) error {
	if !s.lease.Live() || !sameAccount(account, s.pin) {
		return ErrNotPrepared
	}
	return s.Store.PutAccount(ctx, account)
}

type SessionVerifier interface {
	VerifySession(ctx context.Context, homeserver, token, user, device string) error
}

func wireKey(s string, wanted [32]byte) bool {
	return wanted != ([32]byte{}) && s == base64.RawStdEncoding.EncodeToString(wanted[:])
}

// LoadVerified binds the configured client identity, fresh server identity,
// approved cross-signing snapshot, and existing Go Olm account. The caller
// owns the persistent storage, client's HTTP policy, and lifetime lease.
// Neither this method nor the runtime store wrapper performs enrollment or
// calls keys/upload.
func LoadVerified(ctx context.Context, client *mautrix.Client, server SessionVerifier, store crypto.Store, state crypto.StateStore, lease Lease, pin Pin, fresh trust.Result) (*crypto.OlmMachine, error) {
	if client == nil || client.HomeserverURL == nil || server == nil || state == nil || store == nil || lease == nil || !lease.Live() || pin.User == "" || pin.Device == "" ||
		client.AccessToken == "" || string(client.UserID) != pin.User || string(client.DeviceID) != pin.Device ||
		!fresh.Proof.Confirmed || fresh.Proof.User != pin.User || fresh.Proof.Device != pin.Device ||
		fresh.Proof.SigningKey != pin.Signing || fresh.Proof.IdentityKey != pin.Identity || !wireKey(fresh.MasterKey, pin.Master) ||
		pin.Signing == ([32]byte{}) || pin.Identity == ([32]byte{}) {
		return nil, ErrNotPrepared
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err := server.VerifySession(ctx, client.HomeserverURL.String(), client.AccessToken, pin.User, pin.Device); err != nil {
		return nil, errors.Join(ErrNotPrepared, err)
	}
	if !lease.Live() {
		return nil, ErrNotPrepared
	}
	if auth, ok := server.(*focus.Authorization); ok {
		// The client belongs exclusively to this prepared worker. Bind SDK
		// metadata queries to the verified CS endpoint before exposing it.
		client.Client = auth.SDKClientHTTP()
		client.DefaultHTTPRetries = 0
	}
	checked := checkedStore{store, pin, lease}
	machine := crypto.NewOlmMachine(client, nil, checked, state)
	machine.SendKeysMinTrust = id.TrustStateCrossSignedVerified
	machine.ShareKeysMinTrust = id.TrustStateCrossSignedVerified
	// Keep event decryption local. Refresh remote identity only through the
	// restricted and independently pinned device authorization path.
	machine.DisableDecryptKeyFetching = true
	machine.NeedsUnwedgeCallback = func(context.Context, id.UserID, id.SenderKey) {}
	// The RTC identity has no general Megolm-recovery role. To-device
	// media keys go through the explicit call recipient fence instead.
	machine.AllowKeyShare = func(context.Context, *id.Device, event.RequestedKeyInfo) *crypto.KeyShareRejection {
		return &crypto.KeyShareRejectNoResponse
	}
	if err := machine.Load(ctx); err != nil {
		machine.Destroy()
		return nil, err
	}
	if ctx.Err() != nil || !lease.Live() || !sameAccount(machine.GetAccount(), pin) {
		machine.Destroy()
		return nil, ErrNotPrepared
	}
	return machine, nil
}
