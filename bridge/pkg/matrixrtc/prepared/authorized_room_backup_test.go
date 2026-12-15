package prepared

import (
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/backup"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/event"
)

func TestRoomBackupContainsOnlyAnExactAuthorizedMegolmSession(t *testing.T) {
	who := focus.DeviceInboxIdentity{Homeserver: "https://matrix.example.invalid", User: "@ghost:example.invalid", Device: "GO"}
	d, e := newInitialKeyDraft(who)
	if e != nil {
		t.Fatal(e)
	}
	root, e := base64.RawStdEncoding.Strict().DecodeString(d.Public[initialKeyTypes[0]])
	if e != nil {
		t.Fatal(e)
	}
	pin := Pin{User: who.User, Device: who.Device, Master: [32]byte(root)}
	document, e := d.InitialBackupDocument(who, pin)
	if e != nil {
		t.Fatal(e)
	}
	response, e := json.Marshal(map[string]any{"algorithm": document.Algorithm, "auth_data": document.AuthData, "version": "7"})
	if e != nil {
		t.Fatal(e)
	}
	target, e := d.VerifiedInitialRoomBackup(who, pin, response)
	if e != nil || target.Version() != "7" {
		t.Fatal("backup pin did not match")
	}
	session, e := crypto.NewOutboundGroupSession("!room:example.invalid", nil, nil)
	if e != nil {
		t.Fatal(e)
	}
	account := crypto.NewOlmAccount()
	sign, curve, e := account.Internal.IdentityKeys()
	if e != nil {
		t.Fatal(e)
	}
	nonHistory := false
	in, e := crypto.NewInboundGroupSession(curve, sign, session.RoomID, session.Internal.Key(), time.Hour, 30, &nonHistory, false)
	if e != nil {
		t.Fatal(e)
	}
	ok := true
	grant := RoomBackupGrant{Owner: pin, Room: in.RoomID, Session: in.ID(), Sender: curve, Signing: sign, Current: func() bool { return ok }}
	encrypted, e := EncryptAuthorizedRoomBackup(target, grant, in)
	if e != nil || !encrypted.IsVerified || encrypted.FirstMessageIndex != int(in.Internal.FirstKnownIndex()) {
		t.Fatalf("authorized backup was not built: %v", e)
	}
	var item backup.EncryptedSessionData[backup.MegolmSessionData]
	if json.Unmarshal(encrypted.SessionData, &item) != nil {
		t.Fatal("invalid encrypted package")
	}
	secret, e := d.Metadata.VerifyRecoveryKey(d.KeyID, d.Recovery)
	if e != nil {
		t.Fatal(e)
	}
	defer clear(secret.Key)
	seed, e := d.BackupSecret.Decrypt(event.AccountDataMegolmBackupKey.Type, secret)
	if e != nil {
		t.Fatal(e)
	}
	defer clear(seed)
	priv, e := backup.MegolmBackupKeyFromBytes(seed)
	if e != nil {
		t.Fatal(e)
	}
	opened, e := item.Decrypt(priv)
	if e != nil {
		t.Fatal(e)
	}
	actual, e := olm.InboundGroupSessionImport([]byte(opened.SessionKey))
	if e != nil || actual.ID() != in.ID() || opened.SenderKey != curve || opened.SenderClaimedKeys.Ed25519 != sign {
		t.Fatal("restored different session")
	}
	wrong := grant
	wrong.Room = "!other:example.invalid"
	if _, e := EncryptAuthorizedRoomBackup(target, wrong, in); e == nil {
		t.Fatal("encrypted an out-of-scope room")
	}
	ok = false
	if _, e := EncryptAuthorizedRoomBackup(target, grant, in); e == nil {
		t.Fatal("encrypted a retired room scope")
	}
}
