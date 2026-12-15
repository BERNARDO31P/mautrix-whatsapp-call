//go:build cgo

package prepared

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/inbox"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix/id"
)

func testMediaBindings(t *testing.T, f inboxCryptoFixture, epoch uint64) (*mediakey.Scope, mediakey.Binding, mediakey.Binding) {
	t.Helper()
	local := mediakey.Binding{User: f.ownPin.User, Device: f.ownPin.Device, Room: string(fixtureRoom), Slot: "m.call#room", Member: "current-local",
		JoinEpoch: epoch, Format: membership.MSC, DeviceKind: membership.Decrypted}
	remote := local
	remote.User, remote.Device, remote.Member, remote.JoinEpoch = f.proof.User, f.proof.Device, "remote-member", epoch+1
	scope, e := mediakey.NewScope(local, 0, time.Now)
	if e != nil {
		t.Fatal(e)
	}
	if e = scope.AdmitPeer(remote); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(scope.Close)
	return scope, local, remote
}

func mediaKeyCipher(t *testing.T, f inboxCryptoFixture, source mediakey.Binding, k []byte) json.RawMessage {
	t.Helper()
	const kind = "m.rtc.encryption_key"
	plain, e := json.Marshal(map[string]any{"type": kind, "sender": source.User, "recipient": f.ownPin.User,
		"keys": map[string]string{"ed25519": f.senderSign.String()}, "recipient_keys": map[string]string{"ed25519": f.ownSign.String()},
		"content": map[string]any{"room_id": source.Room, "member_id": source.Member, "media_key": map[string]any{"index": 255, "key": base64.RawStdEncoding.EncodeToString(k)}},
	})
	if e != nil {
		t.Fatal(e)
	}
	typ, b, e := f.senderSession.Encrypt(plain)
	if e != nil || typ != id.OlmMsgTypePreKey {
		t.Fatal("fixture didn't produce a genuine restored-session pre-key")
	}
	raw, e := json.Marshal(map[string]any{"type": "m.room.encrypted", "sender": source.User, "content": map[string]any{
		"algorithm": id.AlgorithmOlmV1, "sender_key": f.senderCurve.String(), "ciphertext": map[string]any{
			f.ownCurve.String(): map[string]any{"type": typ, "body": string(b)},
		},
	}})
	if e != nil {
		t.Fatal(e)
	}
	return raw
}

func encryptedTestAudio(t *testing.T, sender mediakey.Binding, material []byte) ([]byte, []byte) {
	t.Helper()
	senderScope, e := mediakey.NewScope(sender, 0, time.Now)
	if e != nil {
		t.Fatal(e)
	}
	defer senderScope.Close()
	change, e := senderScope.PrepareLocal(255, material)
	if e != nil || senderScope.MarkDistributed(change) != nil || senderScope.Activate(change) != nil {
		t.Fatal("fixture sender key activation failed")
	}
	epoch, e := senderScope.CurrentOutbound()
	if e != nil {
		t.Fatal(e)
	}
	enc, e := epoch.NewEncoder(mediakey.Opus)
	if e != nil {
		t.Fatal(e)
	}
	original := []byte{0x78, 0x33, 0x22, 0xf0, 0xab}
	wire, e := enc.EncryptFrame(original)
	if e != nil {
		t.Fatal(e)
	}
	return wire, original
}

func TestActualOlmMediaInboxInstallsAndRetriesTheExactDurableReceipt(t *testing.T) {
	ctx := context.Background()
	f := roomKeyCryptoFixture(t)
	root := t.TempDir()
	db, store := openRoomInboxDB(t, filepath.Join(root, "rtc.sqlite"), f, true)
	defer db.RawDB.Close()
	scope, _, remote := testMediaBindings(t, f, 22)
	var gen [16]byte
	gen[0] = 44
	material := bytes.Repeat([]byte{0x4c}, 32)
	wire := mediaKeyCipher(t, f, remote, material)
	exactDelivery := &MediaDeliveryPermit{Generation: gen, Binding: remote, Sequence: 6, Scope: scope, Current: func() bool { return true }}
	var delivery *MediaDeliveryPermit
	permit := func(context.Context, id.UserID, id.Curve25519) (RoomKeyPermit, error) {
		return RoomKeyPermit{Sender: f.proof, Room: fixtureRoom, Current: func() bool { return true }, Media: delivery}, nil
	}
	sqlInbox, e := OpenSQLRTCInbox(ctx, db, &sync.Mutex{}, store.AccountID, store.PickleKey, f.ownPin, fixtureLease(true), permit, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer sqlInbox.Close()
	s := inbox.Scope{Homeserver: "https://matrix.example.invalid", User: f.ownPin.User, Device: f.ownPin.Device}
	jdir := filepath.Join(root, "to-device")
	ack, e := inbox.Open(jdir, s, func() bool { return true })
	if e != nil {
		t.Fatal(e)
	}
	defer ack.Close()
	fake := &roomInboxFeed{scope: focus.DeviceInboxIdentity{Homeserver: s.Homeserver, User: s.User, Device: s.Device},
		next: focus.DeviceDelta{Position: "pos", Next: "15", Events: []json.RawMessage{wire}}}
	checkNoCursor := func() {
		if _, e := os.Stat(filepath.Join(jdir, "cursor.json")); !errors.Is(e, os.ErrNotExist) {
			t.Fatal("page acknowledged before durable key receipt")
		}
	}
	payload, plain := encryptedTestAudio(t, remote, material)
	decoder, e := scope.NewDecoder(remote, mediakey.Opus, nil)
	if e != nil {
		t.Fatal(e)
	}
	if e = ack.Step(ctx, fake, true, 0, sqlInbox.Apply); !errors.Is(e, ErrMediaRoutePending) {
		t.Fatalf("early authenticated media key was not retained pending route: %v", e)
	}
	checkNoCursor()
	if sessions, e := store.GetSessions(ctx, f.senderCurve); e != nil || len(sessions) != 0 {
		t.Fatal("early media committed a ratchet before receiving its exact route", e)
	}
	delivery = exactDelivery
	if _, e = db.Exec(ctx, `CREATE TRIGGER fail_media_commit BEFORE INSERT ON matrixrtc_olm_media_inbox_receipt
		BEGIN SELECT RAISE(ABORT,'media receipt transaction rollback fixture'); END;`); e != nil {
		t.Fatal(e)
	}
	if e = ack.Step(ctx, fake, true, 0, sqlInbox.Apply); !errors.Is(e, ErrMediaReceiptUnsettled) {
		t.Fatalf("receipt transaction fault hidden: %v", e)
	}
	checkNoCursor()
	if _, e = decoder.DecryptFrame(payload); !errors.Is(e, mediakey.ErrMissingKey) {
		t.Fatal("key installed before atomic Olm commit")
	}
	if _, e = db.Exec(ctx, "DROP TRIGGER fail_media_commit"); e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec(ctx, `CREATE TRIGGER fail_media_ack BEFORE UPDATE ON matrixrtc_olm_media_inbox_receipt
		BEGIN SELECT RAISE(ABORT,'media completion write rollback fixture'); END;`); e != nil {
		t.Fatal(e)
	}
	if e = ack.Step(ctx, fake, true, 0, sqlInbox.Apply); !errors.Is(e, ErrMediaReceiptUnsettled) {
		t.Fatalf("completion evidence fault hidden: %v", e)
	}
	checkNoCursor()
	if decoded, e := decoder.DecryptFrame(payload); e != nil || !bytes.Equal(plain, decoded) {
		t.Fatalf("actual authenticated current media could not be decrypted at key index 255: %v", e)
	}
	if _, e = db.Exec(ctx, "DROP TRIGGER fail_media_ack"); e != nil {
		t.Fatal(e)
	}
	if e = ack.Step(ctx, fake, true, 0, sqlInbox.Apply); e != nil || len(fake.calls) != 1 {
		t.Fatalf("same key iteration was reapplied or journal dropped its pending receipt: %v", e)
	}
	fake.next = focus.DeviceDelta{Position: "next", Next: "15", Events: []json.RawMessage{}}
	if e = ack.Step(ctx, fake, true, 0, sqlInbox.Apply); e != nil || len(fake.calls) != 2 || fake.calls[1].Since != "15" {
		t.Fatal("confirmed key was not acknowledged after just one durable completion")
	}
}

func TestActualOlmMediaInboxAfterRestartRequiresExplicitOldGenerationRetirement(t *testing.T) {
	ctx := context.Background()
	f := roomKeyCryptoFixture(t)
	db, store := openRoomInboxDB(t, filepath.Join(t.TempDir(), "rtc.sqlite"), f, true)
	defer db.RawDB.Close()
	scope, _, remote := testMediaBindings(t, f, 35)
	material := bytes.Repeat([]byte{0x3b}, 32)
	wire := mediaKeyCipher(t, f, remote, material)
	var epoch [16]byte
	epoch[1] = 77
	var checks atomic.Int32
	first := &MediaDeliveryPermit{Generation: epoch, Binding: remote, Sequence: 7, Scope: scope, Current: func() bool {
		return checks.Add(1) == 1 // authorized in SQL; generation ceases before local activation
	}}
	active := first
	permit := func(context.Context, id.UserID, id.Curve25519) (RoomKeyPermit, error) {
		return RoomKeyPermit{Sender: f.proof, Room: fixtureRoom, Current: func() bool { return true }, Media: active}, nil
	}
	owner := &sync.Mutex{}
	var retired atomic.Bool
	open := func() *SQLRoomKeyInbox {
		i, e := OpenSQLRTCInbox(ctx, db, owner, store.AccountID, store.PickleKey, f.ownPin, fixtureLease(true), permit, func(gen [16]byte) bool {
			return gen == epoch && retired.Load()
		})
		if e != nil {
			t.Fatal(e)
		}
		return i
	}
	i := open()
	tag := strings.Repeat("a", 64)
	if e := i.Apply(ctx, tag, wire); !errors.Is(e, ErrMediaReceiptUnsettled) {
		t.Fatal("generation gap acknowledged a key without installation")
	}
	i.Close()
	scope.Close()

	nextScope, _, nextPeer := testMediaBindings(t, f, 43) // same Matrix peer names, separately admitted participation
	var nextEpoch [16]byte
	nextEpoch[1] = 78
	active = &MediaDeliveryPermit{Generation: nextEpoch, Binding: nextPeer, Sequence: 1, Scope: nextScope, Current: func() bool { return true }}
	i = open()
	defer i.Close()
	if e := i.Apply(ctx, tag, wire); !errors.Is(e, ErrMediaReceiptUnsettled) {
		t.Fatal("a restarted owner inferred old call retirement from its fresh generation")
	}
	retired.Store(true)
	if e := i.Apply(ctx, tag, wire); e != nil {
		t.Fatalf("exact irrevocable old generation was not safely settled: %v", e)
	}
	p, _ := encryptedTestAudio(t, remote, material)
	dec, e := nextScope.NewDecoder(nextPeer, mediakey.Opus, nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = dec.DecryptFrame(p); !errors.Is(e, mediakey.ErrMissingKey) {
		t.Fatal("old Olm delivery populated the new call")
	}
}
