package prepared

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestGoOlmMediaKeyWireSetsOnlyTheCurrentPinnedParticipantIndex(t *testing.T) {
	ctx := context.Background()
	own, p, fresh := exampleAccount(t)
	client, server := clientFor(t, p, p.Device)
	if err := own.Internal.GenOneTimeKeys(1); err != nil {
		t.Fatal(err)
	}
	otks, err := own.Internal.OneTimeKeys()
	if err != nil || len(otks) != 1 {
		t.Fatal("could not create fixture OTK")
	}
	_, ownCurve, err := own.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	var oneTime id.Curve25519
	for _, key := range otks {
		oneTime = key
	}
	store := crypto.NewMemoryStore(nil)
	if err = store.PutAccount(ctx, own); err != nil {
		t.Fatal(err)
	}
	mach, err := LoadVerified(ctx, client, server, store, mautrix.NewMemoryStateStore().(crypto.StateStore), fixtureLease(true), p, fresh)
	if err != nil {
		t.Fatal(err)
	}
	defer mach.Destroy()
	remote := crypto.NewOlmAccount()
	senderSign, senderCurve, err := remote.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	dev := &id.Device{DeviceID: "CALLER", UserID: fixtureOther, IdentityKey: senderCurve, SigningKey: senderSign, Trust: id.TrustStateVerified}
	if err = store.PutDevice(ctx, fixtureOther, dev); err != nil {
		t.Fatal(err)
	}
	session, err := remote.Internal.NewOutboundSession(ownCurve, oneTime)
	if err != nil {
		t.Fatal(err)
	}
	const slot = "m.call#room"
	local := mediakey.Binding{Room: string(fixtureRoom), Slot: slot, User: p.User, Device: p.Device, Member: "local", Format: membership.MSC, JoinEpoch: 1, DeviceKind: membership.Decrypted}
	peer := mediakey.Binding{Room: string(fixtureRoom), Slot: slot, User: string(dev.UserID), Device: string(dev.DeviceID), Member: "remote-join", Format: membership.MSC, JoinEpoch: 2, DeviceKind: membership.Decrypted}
	scope, err := mediakey.NewScope(local, 0, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Close()
	if err = scope.AdmitPeer(peer); err != nil {
		t.Fatal(err)
	}
	pack := func(v any) []byte {
		t.Helper()
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	material := bytes.Repeat([]byte{8}, 32)
	plaintext := pack(map[string]any{"sender": dev.UserID, "recipient": p.User, "type": "m.rtc.encryption_key",
		"keys": map[string]string{"ed25519": string(senderSign)}, "recipient_keys": map[string]string{"ed25519": base64.RawStdEncoding.EncodeToString(p.Signing[:])},
		"content": map[string]any{"room_id": fixtureRoom, "member_id": peer.Member,
			"media_key": map[string]any{"index": 255, "key": base64.RawStdEncoding.EncodeToString(material)}}})
	typ, cipher, err := session.Encrypt(plaintext)
	if err != nil {
		t.Fatal(err)
	}
	evt := &event.Event{Sender: dev.UserID, Type: event.ToDeviceEncrypted}
	envelope := pack(map[string]any{"algorithm": "m.olm.v1.curve25519-aes-sha2", "sender_key": senderCurve, "ciphertext": map[string]any{string(ownCurve): map[string]any{"type": typ, "body": string(cipher)}}})
	if err = json.Unmarshal(envelope, &evt.Content); err != nil {
		t.Fatal(err)
	}
	if err = evt.Content.ParseRaw(evt.Type); err != nil {
		t.Fatal(err)
	}
	message := mach.HandleEncryptedEvent(ctx, evt)
	if message == nil {
		t.Fatal("actual Go Olm ciphertext could not be decrypted")
	}
	pub := func(v string) [32]byte {
		b, err := base64.RawStdEncoding.DecodeString(v)
		if err != nil || len(b) != 32 {
			t.Fatal("invalid key fixture")
		}
		return [32]byte(b)
	}
	proof := admission.DeviceProof{User: peer.User, Device: peer.Device, SigningKey: pub(string(senderSign)), IdentityKey: pub(string(senderCurve)), Confirmed: true}
	wrong := proof
	wrong.IdentityKey[0] ^= 1
	if _, err = ImportOlmMediaKey(ctx, fixtureLease(true), p, scope, KeyReceipt{Sequence: 1, Binding: peer, Device: wrong}, message, func() bool { return true }); !errors.Is(err, ErrOlmMediaKey) {
		t.Fatal("invalid fresh identity accepted")
	}
	checkCount := 0
	r := KeyReceipt{Sequence: 1, Binding: peer, Device: proof}
	if _, err = ImportOlmMediaKey(ctx, fixtureLease(true), p, scope, r, message, func() bool { checkCount++; return checkCount == 1 }); !errors.Is(err, mediakey.ErrStaleKey) {
		t.Fatal("revocation between parsing and commit was missed")
	}
	if changed, err := ImportOlmMediaKey(ctx, fixtureLease(true), p, scope, r, message, func() bool { return true }); !changed || err != nil {
		t.Fatalf("valid Olm media key was not installed at 255: %v", err)
	}
	if changed, err := ImportOlmMediaKey(ctx, fixtureLease(true), p, scope, r, message, func() bool { return true }); changed || !errors.Is(err, mediakey.ErrStaleKey) {
		t.Fatal("duplicate receipt was installed again")
	}
	// Drive an actual frame through the receiver selected by the Olm key.
	sender, err := mediakey.NewScope(peer, 0, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	pending, err := sender.PrepareLocal(255, material)
	if err != nil {
		t.Fatal(err)
	}
	if err = sender.MarkDistributed(pending); err != nil {
		t.Fatal(err)
	}
	if err = sender.Activate(pending); err != nil {
		t.Fatal(err)
	}
	tx, err := sender.NewEncoder(mediakey.Opus)
	if err != nil {
		t.Fatal(err)
	}
	rx, err := scope.NewDecoder(peer, mediakey.Opus, nil)
	if err != nil {
		t.Fatal(err)
	}
	original := []byte{0x78, 22, 33, 44}
	wire, err := tx.EncryptFrame(original)
	if err != nil {
		t.Fatal(err)
	}
	if plain, err := rx.DecryptFrame(wire); err != nil || !bytes.Equal(plain, original) {
		t.Fatal("Olm-selected key did not open the protected frame")
	}
	if !scope.RetirePeer(peer) {
		t.Fatal("fixture retirement failed")
	}
	if _, err = rx.DecryptFrame(wire); err == nil {
		t.Fatal("retired participant still decrypts frames")
	}
	r.Sequence = 2
	if changed, err := ImportOlmMediaKey(ctx, fixtureLease(true), p, scope, r, message, func() bool { return true }); changed || !errors.Is(err, mediakey.ErrStaleKey) {
		t.Fatal("old epoch was reinstalled after retirement")
	}
}
