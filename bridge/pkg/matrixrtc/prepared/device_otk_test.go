//go:build cgo && goolm

package prepared

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/goolm/account"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestGoOneTimeKeysPersistBeforeSendAndNeverReuseUncertainIDs(t *testing.T) {
	ctx := context.Background()
	f := recoveryProvisionFixture(t, false)
	f.deviceMissing, f.applyDevice = true, true
	c := openEnrollmentSQL(t, filepath.Join(t.TempDir(), "go-rtc.sqlite"), f, true)
	defer c.DB.RawDB.Close()
	enrolled, e := EnrollDedicatedGoDevice(ctx, f.auth, c, f.recovery)
	if e != nil {
		t.Fatal(e)
	}
	countPrivate := func() int {
		a, e := c.store().GetAccount(ctx)
		if e != nil {
			t.Fatal(e)
		}
		keys := a.Internal.(*account.Account).OTKeys
		for _, k := range keys {
			if !k.Published {
				t.Fatal("a key remained eligible for an accidental repeat")
			}
		}
		return len(keys)
	}
	f.beforeOTKUpload = func(batch map[string]json.RawMessage) {
		a, e := c.store().GetAccount(ctx)
		if e != nil {
			t.Fatal(e)
		}
		persisted := map[string]string{}
		for _, v := range a.Internal.(*account.Account).OTKeys {
			persisted["signed_curve25519:"+v.KeyIDEncoded()] = v.Key.PublicKey.B64Encoded().String()
		}
		for key, data := range batch {
			var x struct {
				Key string `json:"key"`
			}
			ok, e := signatures.VerifySignatureJSON(data, id.UserID(c.User), c.Device, a.SigningKey())
			if e != nil || !ok || json.Unmarshal(data, &x) != nil || persisted[key] != x.Key || x.Key == "" {
				t.Fatal("key was not durably reserved and signed by the actual Go device before submission")
			}
		}
	}
	// The first batch may have been claimed already even though its HTTP
	// response was lost. Simulate lag/no keys visible on the next poll.
	f.applyOTKs, f.otkUploadAmbiguous = false, true
	first, e := ReplenishGoOneTimeKeys(ctx, f.auth, c, enrolled.Pin, 4)
	if !errors.Is(e, ErrOneTimeKeys) || first.UploadConfirmed || first.Reserved != 4 || countPrivate() != 4 {
		t.Fatalf("ambiguous first upload was misreported or local keys lost: %+v %v", first, e)
	}
	f.applyOTKs, f.otkUploadAmbiguous = true, false
	second, e := ReplenishGoOneTimeKeys(ctx, f.auth, c, enrolled.Pin, 4)
	if e != nil || !second.UploadConfirmed || second.Reserved != 4 || second.ServerCount != 4 || countPrivate() != 8 {
		t.Fatalf("verified replacement key batch failed: %+v %v", second, e)
	}
	if len(f.otkUploads) != 2 {
		t.Fatal("unexpected retry loop")
	}
	for id, data := range f.otkUploads[0] {
		if _, exists := f.otkUploads[1][id]; exists {
			t.Fatal("uncertain OTK ID was uploaded twice")
		}
		for _, other := range f.otkUploads[1] {
			if bytes.Equal(data, other) {
				t.Fatal("uncertain key was reused under a new ID")
			}
		}
	}
	// Real Olm uses the committed private key even after it has been
	// marked unavailable for further upload.
	var claimed id.Curve25519
	for _, d := range f.otkUploads[1] {
		var x struct {
			Key id.Curve25519 `json:"key"`
		}
		if json.Unmarshal(d, &x) != nil {
			t.Fatal("bad fixture OTK")
		}
		claimed = x.Key
		break
	}
	sender := crypto.NewOlmAccount()
	sign, curve, e := sender.Internal.IdentityKeys()
	if e != nil {
		t.Fatal(e)
	}
	pub := id.Curve25519(base64.RawStdEncoding.EncodeToString(enrolled.Pin.Identity[:]))
	ed := id.Ed25519(base64.RawStdEncoding.EncodeToString(enrolled.Pin.Signing[:]))
	session, e := sender.Internal.NewOutboundSession(pub, claimed)
	if e != nil {
		t.Fatal(e)
	}
	raw := func(s string) [32]byte {
		b, e := base64.RawStdEncoding.DecodeString(s)
		if e != nil || len(b) != 32 {
			t.Fatal("bad synthetic sender key")
		}
		return [32]byte(b)
	}
	consume, e := OpenSQLRoomKeyInbox(ctx, c.DB, c.Owner, c.AccountID, c.PickleKey, enrolled.Pin, c.Lease, func(context.Context, id.UserID, id.Curve25519) (RoomKeyPermit, error) {
		return RoomKeyPermit{Room: fixtureRoom, Sender: admission.DeviceProof{
			User: string(fixtureOther), Device: "REMOTE", SigningKey: raw(sign.String()), IdentityKey: raw(curve.String()), Confirmed: true,
		}, Current: func() bool { return true }}, nil
	})
	if e != nil {
		t.Fatal(e)
	}
	defer consume.Close()
	keyFixture := inboxCryptoFixture{ownPin: enrolled.Pin, ownCurve: pub, ownSign: ed, senderSign: sign, senderCurve: curve, senderSession: session}
	msg, group, _ := keyFixture.payload(t, fixtureRoom, event.ToDeviceRoomKey.Type, fixtureOther)
	f.otkCount--
	if e = consume.Apply(ctx, strings.Repeat("c", 64), msg); e != nil || countPrivate() != 7 {
		t.Fatalf("real inbound pre-key did not use and retire the preserved locally published key: %v", e)
	}
	stored, e := c.store().GetGroupSession(ctx, fixtureRoom, group.ID())
	if e != nil || stored == nil || stored.Internal.FirstKnownIndex() != 0 {
		t.Fatal("key claim did not lead to durable authorized Megolm")
	}
	next, e := ReplenishGoOneTimeKeys(ctx, f.auth, c, enrolled.Pin, 4)
	if e != nil || next.Reserved != 1 || next.ServerCount != 4 || countPrivate() != 8 {
		t.Fatal("replenishment did not respect private capacity and published count")
	}
}

func TestGoOneTimeKeysRefusesServerCountWithoutMatchingLocalInventory(t *testing.T) {
	ctx := context.Background()
	f := recoveryProvisionFixture(t, false)
	f.deviceMissing, f.applyDevice = true, true
	c := openEnrollmentSQL(t, filepath.Join(t.TempDir(), "go-rtc.sqlite"), f, true)
	defer c.DB.RawDB.Close()
	enrolled, e := EnrollDedicatedGoDevice(ctx, f.auth, c, f.recovery)
	if e != nil {
		t.Fatal(e)
	}
	f.otkCount = 10
	if _, e = ReplenishGoOneTimeKeys(ctx, f.auth, c, enrolled.Pin, 20); !errors.Is(e, ErrOneTimeKeys) || len(f.otkUploads) != 0 {
		t.Fatal("one-time keys uploaded despite server key inventory from unknown origin")
	}
}
