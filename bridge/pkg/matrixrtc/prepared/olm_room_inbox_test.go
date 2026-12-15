//go:build cgo

package prepared

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/inbox"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type roomInboxFeed struct {
	scope focus.DeviceInboxIdentity
	calls []focus.DeviceSyncRequest
	next  focus.DeviceDelta
}

func (f *roomInboxFeed) DeviceIdentity() focus.DeviceInboxIdentity { return f.scope }
func (f *roomInboxFeed) ReadDeviceDelta(_ context.Context, req focus.DeviceSyncRequest) (focus.DeviceDelta, error) {
	f.calls = append(f.calls, req)
	return f.next, nil
}

type inboxCryptoFixture struct {
	ownPin        Pin
	own           *crypto.OlmAccount
	ownCurve      id.Curve25519
	ownSign       id.Ed25519
	senderCurve   id.Curve25519
	senderSign    id.Ed25519
	senderSession olm.Session
	proof         admission.DeviceProof
}

func roomKeyCryptoFixture(t *testing.T) inboxCryptoFixture {
	t.Helper()
	own, p, _ := exampleAccount(t)
	ownSign, ownCurve, e := own.Internal.IdentityKeys()
	if e != nil {
		t.Fatal(e)
	}
	if e = own.Internal.GenOneTimeKeys(1); e != nil {
		t.Fatal(e)
	}
	otks, e := own.Internal.OneTimeKeys()
	if e != nil || len(otks) != 1 {
		t.Fatal("fixture OTK unavailable")
	}
	var otk id.Curve25519
	for _, k := range otks {
		otk = k
	}
	sender := crypto.NewOlmAccount()
	sign, curve, e := sender.Internal.IdentityKeys()
	if e != nil {
		t.Fatal(e)
	}
	out, e := sender.Internal.NewOutboundSession(ownCurve, otk)
	if e != nil {
		t.Fatal(e)
	}
	raw := func(s string) [32]byte {
		b, e := base64.RawStdEncoding.DecodeString(s)
		if e != nil || len(b) != 32 {
			t.Fatal("fixture identity malformed")
		}
		return [32]byte(b)
	}
	return inboxCryptoFixture{p, own, ownCurve, ownSign, curve, sign, out, admission.DeviceProof{
		User: string(fixtureOther), Device: "REMOTE", SigningKey: raw(sign.String()), IdentityKey: raw(curve.String()), Confirmed: true,
	}}
}

func (f inboxCryptoFixture) payload(t *testing.T, room id.RoomID, eventType string, sender id.UserID) (json.RawMessage, olm.OutboundGroupSession, id.OlmMsgType) {
	t.Helper()
	group, err := olm.NewOutboundGroupSession()
	if err != nil {
		t.Fatal(err)
	}
	key := event.RoomKeyEventContent{Algorithm: id.AlgorithmMegolmV1, RoomID: room, SessionID: group.ID(), SessionKey: group.Key()}
	plain, err := json.Marshal(map[string]any{
		"type": eventType, "sender": sender, "recipient": f.ownPin.User,
		"keys": map[string]string{"ed25519": f.senderSign.String()}, "recipient_keys": map[string]string{"ed25519": f.ownSign.String()},
		"content": key,
	})
	if err != nil {
		t.Fatal(err)
	}
	kind, body, err := f.senderSession.Encrypt(plain)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(map[string]any{"type": "m.room.encrypted", "sender": fixtureOther, "content": map[string]any{
		"algorithm": id.AlgorithmOlmV1, "sender_key": f.senderCurve, "ciphertext": map[string]any{
			f.ownCurve.String(): map[string]any{"body": string(body), "type": kind},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return b, group, kind
}

func openRoomInboxDB(t *testing.T, path string, fixture inboxCryptoFixture, upgrade bool) (*dbutil.Database, *crypto.SQLCryptoStore) {
	t.Helper()
	raw, e := sql.Open("sqlite3", path+"?_busy_timeout=5000&_synchronous=FULL")
	if e != nil {
		t.Fatal(e)
	}
	raw.SetMaxOpenConns(1)
	db, e := dbutil.NewWithDB(raw, "sqlite3")
	if e != nil {
		t.Fatal(e)
	}
	pickle := bytes.Repeat([]byte{0xe8}, 32)
	store := crypto.NewSQLCryptoStore(db, nil, "isolated-rtc-account", id.DeviceID(fixture.ownPin.Device), pickle)
	if upgrade {
		ctx := context.Background()
		if e = store.DB.Upgrade(ctx); e != nil {
			t.Fatal(e)
		}
		if e = store.PutAccount(ctx, fixture.own); e != nil {
			t.Fatal(e)
		}
	}
	return db, store
}

func TestActualOlmRoomKeyRollbackDoesNotAdvanceJournalOrLoseOneTimeKey(t *testing.T) {
	ctx := context.Background()
	f := roomKeyCryptoFixture(t)
	encrypted, group, msgKind := f.payload(t, fixtureRoom, event.ToDeviceRoomKey.Type, fixtureOther)
	if msgKind != id.OlmMsgTypePreKey {
		t.Fatal("fixture does not consume a real pre-key")
	}
	root := t.TempDir()
	path := filepath.Join(root, "rtc-crypto.sqlite")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	db, store := openRoomInboxDB(t, path, f, true)
	mux := &sync.Mutex{}
	resolve := func(_ context.Context, user id.UserID, key id.Curve25519) (RoomKeyPermit, error) {
		if user != fixtureOther || key != f.senderCurve {
			return RoomKeyPermit{}, ErrRoomKeyInbox
		}
		return RoomKeyPermit{Sender: f.proof, Room: fixtureRoom, MaxAge: 15 * time.Minute, MaxMessages: 9, Current: func() bool { return true }}, nil
	}
	openConsumer := func(db *dbutil.Database, store *crypto.SQLCryptoStore) *SQLRoomKeyInbox {
		c, e := OpenSQLRoomKeyInbox(ctx, db, mux, store.AccountID, store.PickleKey, f.ownPin, fixtureLease(true), resolve)
		if e != nil {
			t.Fatal(e)
		}
		return c
	}
	fsScope := inbox.Scope{Homeserver: "https://matrix.example.invalid", User: f.ownPin.User, Device: f.ownPin.Device}
	journal := filepath.Join(root, "to-device")
	openJournal := func() *inbox.Inbox {
		j, e := inbox.Open(journal, fsScope, func() bool { return true })
		if e != nil {
			t.Fatal(e)
		}
		return j
	}
	consumer, ack := openConsumer(db, store), openJournal()
	feed := &roomInboxFeed{scope: focus.DeviceInboxIdentity{Homeserver: fsScope.Homeserver, User: fsScope.User, Device: fsScope.Device},
		next: focus.DeviceDelta{Position: "p0", Next: "4", Events: []json.RawMessage{encrypted}}}
	if _, err = db.Exec(ctx, `CREATE TRIGGER test_abort_receipt BEFORE INSERT ON matrixrtc_olm_room_inbox_receipt
	 BEGIN SELECT RAISE(ABORT,'fixture transaction failed immediately before durable receipt'); END;`); err != nil {
		t.Fatal(err)
	}
	// Real Olm has decrypted the pre-key and prepared writes before this
	// SQL trigger fires. The outer inbox must not move its server cursor.
	if err = ack.Step(ctx, feed, true, 0, consumer.Apply); !errors.Is(err, ErrRoomKeyInbox) || len(feed.calls) != 1 || feed.calls[0].Since != "" {
		t.Fatalf("receipt failure did not stop the cursor: %v", err)
	}
	if _, e := os.Stat(filepath.Join(journal, "cursor.json")); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("cursor moved despite failed crypto transaction")
	}
	if got, e := consumer.store().GetGroupSession(ctx, fixtureRoom, group.ID()); e != nil || got != nil {
		t.Fatal("Megolm state escaped SQL rollback")
	}
	if got, e := consumer.store().GetSessions(ctx, f.senderCurve); e != nil || len(got) != 0 {
		t.Fatal("Olm ratchet escaped SQL rollback")
	}
	failedAccount, e := consumer.store().GetAccount(ctx)
	if e != nil {
		t.Fatal(e)
	}
	otks, e := failedAccount.Internal.OneTimeKeys()
	if e != nil || len(otks) != 1 {
		t.Fatal("one-time pre-key was removed by a rolled-back operation")
	}
	consumer.Close()
	if err = ack.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.RawDB.Close(); err != nil {
		t.Fatal(err)
	}

	db, store = openRoomInboxDB(t, path, f, false)
	defer db.RawDB.Close()
	if _, err = db.Exec(ctx, "DROP TRIGGER test_abort_receipt"); err != nil {
		t.Fatal(err)
	}
	consumer, ack = openConsumer(db, store), openJournal()
	defer consumer.Close()
	defer ack.Close()
	if err = ack.Step(ctx, feed, true, 0, consumer.Apply); err != nil || len(feed.calls) != 1 {
		t.Fatalf("persisted pending page did not recover on reopen: %v", err)
	}
	// The recovered Go room key decrypts real subsequent Megolm state.
	const membership = "synthetic encrypted membership after reopened committed key"
	megolm, e := group.Encrypt([]byte(membership))
	if e != nil {
		t.Fatal(e)
	}
	stored, e := consumer.store().GetGroupSession(ctx, fixtureRoom, group.ID())
	if e != nil || stored == nil || stored.MaxMessages != 9 || stored.MaxAge != (15*time.Minute).Milliseconds() {
		t.Fatalf("wrong persisted room binding or policy: %v", e)
	}
	cleartext, _, e := stored.Internal.Decrypt(megolm)
	if e != nil || string(cleartext) != membership {
		t.Fatal("reopened Megolm state did not decrypt the known membership")
	}
	// Same underlying ciphertext in a later server page uses a different
	// delivery receipt; it is idempotent, with no ratchet reapplication.
	feed.next = focus.DeviceDelta{Position: "p1", Next: "5", Events: []json.RawMessage{encrypted}}
	if err = ack.Step(ctx, feed, true, 0, consumer.Apply); err != nil || len(feed.calls) != 2 || feed.calls[1].Since != "4" {
		t.Fatal("durably applied cursor was not acknowledged exactly once")
	}
	var n int
	if err = db.QueryRow(ctx, "SELECT COUNT(*) FROM matrixrtc_olm_room_inbox_receipt").Scan(&n); err != nil || n != 1 {
		t.Fatal("duplicate page created a second crypto receipt")
	}
	after, e := consumer.store().GetAccount(ctx)
	if e != nil {
		t.Fatal(e)
	}
	otks, e = after.Internal.OneTimeKeys()
	if e != nil || len(otks) != 0 {
		t.Fatal("committed one-time pre-key remained available")
	}
}

func TestActualOlmInboxDoesNotAcknowledgeWrongRoomUnknownTypeOrNestedTransaction(t *testing.T) {
	ctx := context.Background()
	f := roomKeyCryptoFixture(t)
	db, store := openRoomInboxDB(t, filepath.Join(t.TempDir(), "rtc.sqlite"), f, true)
	defer db.RawDB.Close()
	consumer, e := OpenSQLRoomKeyInbox(ctx, db, &sync.Mutex{}, store.AccountID, store.PickleKey, f.ownPin, fixtureLease(true), func(context.Context, id.UserID, id.Curve25519) (RoomKeyPermit, error) {
		return RoomKeyPermit{Sender: f.proof, Room: fixtureRoom, Current: func() bool { return true }}, nil
	})
	if e != nil {
		t.Fatal(e)
	}
	defer consumer.Close()
	wrongRoom, group, _ := f.payload(t, "!outside:example.invalid", event.ToDeviceRoomKey.Type, fixtureOther)
	if e = consumer.Apply(ctx, strings.Repeat("1", 64), wrongRoom); !errors.Is(e, ErrRoomKeyInbox) {
		t.Fatal("wrong room accepted")
	}
	if got, e := consumer.store().GetGroupSession(ctx, "!outside:example.invalid", group.ID()); e != nil || got != nil {
		t.Fatal("foreign room key persisted")
	}
	unsupported, _, _ := f.payload(t, fixtureRoom, "m.rtc.encryption_key", fixtureOther)
	if e = consumer.Apply(ctx, strings.Repeat("2", 64), unsupported); !errors.Is(e, ErrInboxEventUnsupported) {
		t.Fatalf("unsupported content was swallowed: %v", e)
	}
	good, group, _ := f.payload(t, fixtureRoom, event.ToDeviceRoomKey.Type, fixtureOther)
	if e = db.DoTxn(ctx, nil, func(tx context.Context) error {
		return consumer.Apply(tx, strings.Repeat("3", 64), good)
	}); !errors.Is(e, ErrRoomKeyInbox) {
		t.Fatal("nested transaction could acknowledge before outer commit")
	}
	if got, e := consumer.store().GetGroupSession(ctx, fixtureRoom, group.ID()); e != nil || got != nil {
		t.Fatal("nested inbox unexpectedly persisted")
	}
	if e = consumer.Apply(ctx, strings.Repeat("3", 64), good); e != nil {
		t.Fatalf("rollback/non-admitted content mutated the next genuine key: %v", e)
	}
}
