package prepared

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

var deviceSessionLanes [64]sync.Mutex

// ensureScopedOlmSession establishes a new Olm channel only after a remote
// device was independently approved and from one signed one-time key for that
// exact device. The cryptographic library's broad refresh is not trusted as
// recipient authorization.
func ensureScopedOlmSession(ctx context.Context, m *crypto.OlmMachine, auth *focus.Authorization, expected *id.Device, readDevice func() (*id.Device, error), live func() bool) error {
	if expected == nil || !live() {
		return ErrStaleKeyDelivery
	}
	conn := sha256.Sum256([]byte(string(m.Client.UserID) + "\x00" + string(m.Client.DeviceID) + "\x00" + string(expected.UserID) + "\x00" + string(expected.DeviceID)))
	strand := &deviceSessionLanes[conn[0]%uint8(len(deviceSessionLanes))]
	strand.Lock()
	defer strand.Unlock()
	stillPlausible := func() bool {
		if !live() {
			return false
		}
		d, err := readDevice()
		return err == nil && d != nil && d.IdentityKey == expected.IdentityKey && d.SigningKey == expected.SigningKey
	}
	if !stillPlausible() {
		return ErrStaleKeyDelivery
	}
	existing, err := m.CryptoStore.GetLatestSession(ctx, expected.IdentityKey)
	if err != nil {
		return errors.Join(ErrStaleKeyDelivery, err)
	}
	if existing != nil {
		return nil
	}
	attempt, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	raw, err := auth.ClaimScopedSignedOneTimeKey(attempt, string(expected.UserID), string(expected.DeviceID), stillPlausible)
	if err != nil {
		return errors.Join(ErrStaleKeyDelivery, err)
	}
	var one struct {
		Key string `json:"key"`
	}
	if strictjson.Decode(raw, &one, false) != nil {
		return ErrStaleKeyDelivery
	}
	decoded, err := base64.RawStdEncoding.Strict().DecodeString(one.Key)
	if err != nil || len(decoded) != 32 {
		return ErrStaleKeyDelivery
	}
	ok, err := signatures.VerifySignatureJSON(raw, expected.UserID, string(expected.DeviceID), expected.SigningKey)
	if err != nil || !ok || attempt.Err() != nil || !stillPlausible() {
		return ErrStaleKeyDelivery
	}
	account := m.GetAccount()
	if account == nil || account.Internal == nil {
		return ErrStaleKeyDelivery
	}
	session, err := account.Internal.NewOutboundSession(expected.IdentityKey, id.Curve25519(one.Key))
	if err != nil || !stillPlausible() {
		return errors.Join(ErrStaleKeyDelivery, err)
	}
	now := time.Now()
	own := &crypto.OlmSession{Internal: session, ExpirationMixin: crypto.ExpirationMixin{TimeMixin: crypto.TimeMixin{
		CreationTime: now, LastEncryptedTime: now, LastDecryptedTime: now,
	}}}
	return m.CryptoStore.AddSession(ctx, expected.IdentityKey, own)
}
