package prepared

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var ErrOlmRatchetWrite = errors.New("Go MatrixRTC Olm ratchet could not be committed before sending")

var deliveryLanes = func() (v [64]chan struct{}) {
	for i := range v {
		v[i] = make(chan struct{}, 1)
	}
	return
}()

func enterOlmDelivery(ctx context.Context, own id.UserID, ownDevice id.DeviceID, user id.UserID, device id.DeviceID) (func(), error) {
	key := sha256.Sum256([]byte(string(own) + "\x00" + string(ownDevice) + "\x00" + string(user) + "\x00" + string(device)))
	ch := deliveryLanes[key[0]%uint8(len(deliveryLanes))]
	select {
	case ch <- struct{}{}:
		if e := ctx.Err(); e != nil {
			<-ch
			return nil, e
		}
		return func() { <-ch }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func exactLocalDeviceKeys(m *crypto.OlmMachine, a *crypto.OlmAccount) (*mautrix.DeviceKeys, error) {
	u, d := m.Client.UserID, m.Client.DeviceID
	if store, ok := m.CryptoStore.(localDeviceDocument); ok {
		if raw := store.localDeviceDocument(); len(raw) > 0 {
			var stored mautrix.DeviceKeys
			if strictjson.Decode(raw, &stored, false) != nil || stored.UserID != u || stored.DeviceID != d ||
				stored.Keys.GetEd25519(d) != a.SigningKey() || stored.Keys.GetCurve25519(d) != a.IdentityKey() {
				return nil, ErrStaleKeyDelivery
			}
			good, e := signatures.VerifySignatureJSON(raw, u, string(d), a.SigningKey())
			if e != nil || !good {
				return nil, ErrStaleKeyDelivery
			}
			return &stored, nil
		}
	}
	// The isolated prepared-device fixture may not have a retained public
	// cross-sign record. Sign only this account's exact public device keys.
	keys := &mautrix.DeviceKeys{UserID: u, DeviceID: d, Algorithms: []id.Algorithm{id.AlgorithmMegolmV1, id.AlgorithmOlmV1}, Keys: map[id.DeviceKeyID]string{
		id.NewDeviceKeyID(id.KeyAlgorithmEd25519, d):    a.SigningKey().String(),
		id.NewDeviceKeyID(id.KeyAlgorithmCurve25519, d): a.IdentityKey().String(),
	}}
	sig, e := a.SignJSON(keys)
	if e != nil {
		return nil, ErrStaleKeyDelivery
	}
	keys.Signatures = signatures.NewSingleSignature(u, id.KeyAlgorithmEd25519, string(d), sig)
	return keys, nil
}

func encodeScopedOlm(ctx context.Context, m *crypto.OlmMachine, d *id.Device, kind event.Type, content event.Content, live func() bool) (json.RawMessage, error) {
	account := m.GetAccount()
	if account == nil || account.Internal == nil || !live() {
		return nil, ErrStaleKeyDelivery
	}
	session, e := m.CryptoStore.GetLatestSession(ctx, d.IdentityKey)
	if e != nil || session == nil || session.Internal == nil {
		return nil, ErrStaleKeyDelivery
	}
	keys, e := exactLocalDeviceKeys(m, account)
	if e != nil {
		return nil, e
	}
	plain, e := json.Marshal(&crypto.DecryptedOlmEvent{
		Sender: m.Client.UserID, SenderDeviceKeys: keys, Keys: crypto.OlmEventKeys{Ed25519: account.SigningKey()},
		Recipient: d.UserID, RecipientKeys: crypto.OlmEventKeys{Ed25519: d.SigningKey}, Type: kind, Content: content,
	})
	defer clear(plain)
	if e != nil || len(plain) == 0 || len(plain) > 48<<10 || !live() {
		return nil, ErrStaleKeyDelivery
	}
	// The SDK convenience encryptor logs failed ratchet updates but still
	// returns ciphertext. Encrypt a cloned session, then persist the
	// advanced state before it may leave this process.
	var wrapping [32]byte
	if _, e = rand.Read(wrapping[:]); e != nil {
		return nil, ErrOlmRatchetWrite
	}
	defer clear(wrapping[:])
	pickle, e := session.Internal.Pickle(wrapping[:])
	defer clear(pickle)
	if e != nil {
		return nil, ErrOlmRatchetWrite
	}
	next := *session
	next.Internal = olm.NewBlankSession()
	if e = next.Internal.Unpickle(pickle, wrapping[:]); e != nil {
		return nil, ErrOlmRatchetWrite
	}
	typ, enc, e := next.Encrypt(plain)
	defer clear(enc)
	if e != nil || !live() {
		return nil, ErrStaleKeyDelivery
	}
	saved := *session
	// SQL persists the pointer passed to UpdateSession, whereas the
	// memory store's save callback serializes its existing pointer.
	*session = next
	if e = m.CryptoStore.UpdateSession(ctx, d.IdentityKey, session); e != nil {
		*session = saved
		return nil, ErrOlmRatchetWrite
	}
	if !live() {
		return nil, ErrStaleKeyDelivery
	}
	return json.Marshal(&event.EncryptedEventContent{
		Algorithm: id.AlgorithmOlmV1, SenderKey: account.IdentityKey(), OlmCiphertext: event.OlmCiphertexts{
			d.IdentityKey: {Type: typ, Body: string(enc)},
		},
	})
}
