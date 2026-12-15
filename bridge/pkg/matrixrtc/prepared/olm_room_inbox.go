package prepared

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var (
	ErrRoomKeyInbox          = errors.New("MatrixRTC encrypted room-key inbox could not commit")
	ErrRoomRoutePending      = errors.New("encrypted RTC event awaits an independently authorized room route")
	ErrMediaRoutePending     = errors.New("authenticated RTC media key awaits its exact call scope")
	ErrInboxEventUnsupported = errors.New("encrypted event has no durable Go RTC inbox handler")
)

const (
	maxEncryptedRoomKey = 64 << 10
	defaultInboxMaxAge  = 7 * 24 * time.Hour
)

// RoomKeyPermit is issued by the worker that independently verified the
// sender's device, current room membership and expected RTC room encryption.
// Current must be a nonblocking local check; it must not perform I/O.
type RoomKeyPermit struct {
	Sender      admission.DeviceProof
	Room        id.RoomID
	MaxAge      time.Duration
	MaxMessages int
	Current     func() bool
	Media       *MediaDeliveryPermit
}

type RoomKeyResolver func(context.Context, id.UserID, id.Curve25519) (RoomKeyPermit, error)

// SQLRoomKeyInbox durably accepts direct room keys and opted-in media keys for the
// prepared RTC device. Callers must serialize all Olm account mutations
// through the same device owner. Do not run a second SDK syncer against this
// store: long-lived crypto stores cache accounts and Olm sessions in memory.
type SQLRoomKeyInbox struct {
	db        *dbutil.Database
	owner     *sync.Mutex // shared with any other crypto operations for this RTC device
	accountID string
	pickle    []byte
	pin       Pin
	lease     Lease
	resolve   RoomKeyResolver
	staged    *stagedMedia
	retired   func([16]byte) bool
}

// OpenSQLRoomKeyInbox opens an existing dedicated Go crypto account. The
// caller already verified the device session, the persistent owner and lease.
// This initializes only the receipt table, not the Matrix device or SDK store.
func OpenSQLRoomKeyInbox(ctx context.Context, db *dbutil.Database, owner *sync.Mutex, accountID string, pickle []byte, pin Pin, lease Lease, resolve RoomKeyResolver) (*SQLRoomKeyInbox, error) {
	return openSQLRTCInbox(ctx, db, owner, accountID, pickle, pin, lease, resolve, nil)
}

// OpenSQLRTCInbox adds the optional exact media-generation retirement
// oracle. Without a definite retired generation, a lost media install
// remains unsettled after restart.
func OpenSQLRTCInbox(ctx context.Context, db *dbutil.Database, owner *sync.Mutex, accountID string, pickle []byte, pin Pin, lease Lease, resolve RoomKeyResolver, retired func([16]byte) bool) (*SQLRoomKeyInbox, error) {
	return openSQLRTCInbox(ctx, db, owner, accountID, pickle, pin, lease, resolve, retired)
}

func openSQLRTCInbox(ctx context.Context, db *dbutil.Database, owner *sync.Mutex, accountID string, pickle []byte, pin Pin, lease Lease, resolve RoomKeyResolver, retired func([16]byte) bool) (*SQLRoomKeyInbox, error) {

	if ctx == nil || ctx.Err() != nil || db == nil || owner == nil || accountID == "" || len(accountID) > 512 || len(pickle) < 32 || len(pickle) > 64 ||
		pin.User == "" || pin.Device == "" || pin.Signing == ([32]byte{}) || pin.Identity == ([32]byte{}) ||
		lease == nil || !lease.Live() || resolve == nil {
		return nil, ErrRoomKeyInbox
	}
	if _, nested := db.Execable(ctx).(dbutil.Transaction); nested {
		return nil, ErrRoomKeyInbox
	}
	i := &SQLRoomKeyInbox{db: db, owner: owner, accountID: accountID, pickle: append([]byte(nil), pickle...), pin: pin, lease: lease, resolve: resolve, retired: retired}
	i.owner.Lock()
	defer i.owner.Unlock()
	err := db.DoTxn(ctx, nil, func(tx context.Context) error {
		if _, e := i.account(tx, i.store()); e != nil {
			return e
		}
		_, e := db.Exec(tx, `CREATE TABLE IF NOT EXISTS matrixrtc_olm_room_inbox_receipt (
			account_id TEXT NOT NULL, ciphertext_hash BYTEA NOT NULL,
			sender_key TEXT NOT NULL, sender_signing TEXT NOT NULL,
			sender_user TEXT NOT NULL, sender_device TEXT NOT NULL, olm_kind INTEGER NOT NULL,
			room_id TEXT NOT NULL, delivery_receipt TEXT NOT NULL,
			PRIMARY KEY (account_id, ciphertext_hash)
		)`)
		if e != nil || createMediaReceiptTable(tx, i) != nil || !i.current(tx) {
			return ErrRoomKeyInbox
		}
		return nil
	})
	if err != nil {
		clear(i.pickle)
		return nil, errors.Join(ErrRoomKeyInbox, err)
	}
	return i, nil
}

// Close drops the local copy of the store wrapping key. It does not close
// the shared SQL connection and is not a claim of physical key erasure.
func (i *SQLRoomKeyInbox) Close() {
	if i == nil {
		return
	}
	i.owner.Lock()
	defer i.owner.Unlock()
	clear(i.pickle)
	i.pickle = nil
	if i.staged != nil {
		i.staged.key.Clear()
		i.staged = nil
	}
}

func (i *SQLRoomKeyInbox) store() *crypto.SQLCryptoStore {
	// New cache for each owned operation: a SQL rollback must not leave a
	// decrypted ratchet or removed OTK in a cache used by the next attempt.
	return crypto.NewSQLCryptoStore(i.db, nil, i.accountID, id.DeviceID(i.pin.Device), i.pickle)
}

func (i *SQLRoomKeyInbox) current(ctx context.Context) bool {
	return i != nil && len(i.pickle) > 0 && ctx.Err() == nil && i.lease.Live()
}

func (i *SQLRoomKeyInbox) account(ctx context.Context, store *crypto.SQLCryptoStore) (*crypto.OlmAccount, error) {
	if !i.current(ctx) {
		return nil, ErrRoomKeyInbox
	}
	dev, e := store.FindDeviceID(ctx)
	if e != nil || string(dev) != i.pin.Device {
		return nil, ErrRoomKeyInbox
	}
	account, e := store.GetAccount(ctx)
	if e != nil || !sameAccount(account, i.pin) {
		return nil, ErrRoomKeyInbox
	}
	return account, nil
}

// To-device envelope IDs, if present, must not contradict the prepared login.
type inboundCipher struct {
	Sender  id.UserID   `json:"sender"`
	Kind    string      `json:"type"`
	User    id.UserID   `json:"to_user_id"`
	Device  id.DeviceID `json:"to_device_id"`
	Room    id.RoomID   `json:"room_id"`
	Content struct {
		Algorithm  id.Algorithm  `json:"algorithm"`
		SenderKey  id.Curve25519 `json:"sender_key"`
		Ciphertext map[id.Curve25519]struct {
			Body string         `json:"body"`
			Type *id.OlmMsgType `json:"type"`
		} `json:"ciphertext"`
	} `json:"content"`
}

type authorizedRoomKey struct {
	Sender         id.UserID           `json:"sender"`
	Recipient      id.UserID           `json:"recipient"`
	Keys           crypto.OlmEventKeys `json:"keys"`
	RecipientKeys  crypto.OlmEventKeys `json:"recipient_keys"`
	Kind           string              `json:"type"`
	EmbeddedDevice *struct {
		User   id.UserID         `json:"user_id"`
		Device id.DeviceID       `json:"device_id"`
		Keys   map[string]string `json:"keys"`
	} `json:"sender_device_keys"`
	Content json.RawMessage `json:"content"`
}

// Apply is the durable consumer boundary for the encrypted device inbox.
// Unknown content is not acknowledged. Exactly one verified sender and
// permitted room are allowed; there is no network fallback or key forwarding.
func (i *SQLRoomKeyInbox) Apply(ctx context.Context, receipt string, raw json.RawMessage) error {
	if i == nil || ctx == nil || ctx.Err() != nil || !i.lease.Live() ||
		len(raw) == 0 || len(raw) > maxEncryptedRoomKey || len(receipt) != 64 {
		return ErrRoomKeyInbox
	}
	if _, nested := i.db.Execable(ctx).(dbutil.Transaction); nested {
		return ErrRoomKeyInbox
	}
	if _, err := hex.DecodeString(receipt); err != nil || strings.ToLower(receipt) != receipt {
		return ErrRoomKeyInbox
	}
	var wire inboundCipher
	if strictjson.Decode(raw, &wire, false) != nil || wire.Kind != event.ToDeviceEncrypted.Type ||
		wire.Content.Algorithm != id.AlgorithmOlmV1 || wire.Room != "" ||
		wire.User != "" && string(wire.User) != i.pin.User || wire.Device != "" && string(wire.Device) != i.pin.Device ||
		wire.Sender == "" || len(wire.Sender) > 512 || len(wire.Content.Ciphertext) > 64 {
		return ErrRoomKeyInbox
	}
	localKey := id.Curve25519(base64.RawStdEncoding.EncodeToString(i.pin.Identity[:]))
	msg, ok := wire.Content.Ciphertext[localKey]
	if !ok || msg.Type == nil || (*msg.Type != id.OlmMsgTypePreKey && *msg.Type != id.OlmMsgTypeMsg) || msg.Body == "" {
		return ErrRoomKeyInbox
	}
	body, err := base64.RawStdEncoding.Strict().DecodeString(msg.Body)
	if err != nil || len(body) == 0 || base64.RawStdEncoding.EncodeToString(body) != msg.Body {
		return ErrRoomKeyInbox
	}
	hash := sha256.Sum256(body)
	// Only the independent proof resolver may perform I/O; resolve before
	// the device owner lock and transaction, then fence using Current.
	permit, err := i.resolve(ctx, wire.Sender, wire.Content.SenderKey)
	if err != nil {
		return errors.Join(ErrRoomKeyInbox, err)
	}
	dev := permit.Sender
	if permit.Current == nil || !permit.Current() || !dev.Confirmed || dev.User != string(wire.Sender) ||
		dev.Device == "" || len(dev.Device) > 255 || dev.SigningKey == ([32]byte{}) ||
		!wireKey(wire.Content.SenderKey.String(), dev.IdentityKey) ||
		!strings.HasPrefix(string(permit.Room), "!") || len(permit.Room) > 512 ||
		permit.MaxAge < 0 || permit.MaxAge > defaultInboxMaxAge || permit.MaxMessages < 0 || permit.MaxMessages > 10000 {
		return ErrRoomKeyInbox
	}
	signing := id.Ed25519(base64.RawStdEncoding.EncodeToString(dev.SigningKey[:]))
	i.owner.Lock()
	defer i.owner.Unlock()
	active := func() bool { return i.current(ctx) && permit.Current() }
	if !active() {
		return ErrRoomKeyInbox
	}
	if i.staged != nil && i.staged.digest != hash {
		return ErrMediaReceiptUnsettled
	}
	var media mediaReceipt
	var stage *stagedMedia
	defer func() {
		if stage != nil && i.staged != stage {
			stage.key.Clear()
		}
	}()
	err = i.db.DoTxn(ctx, nil, func(tx context.Context) error {
		var mediaErr error
		media, mediaErr = i.loadMediaReceipt(tx, hash, wire.Content.SenderKey.String(), signing.String(), dev.User, dev.Device, string(permit.Room), int(*msg.Type))
		if mediaErr != nil {
			return mediaErr
		}
		if media.found {
			return nil
		}
		var savedSender, savedSigning, savedUser, savedDevice, savedRoom string
		var savedKind id.OlmMsgType
		e := i.db.QueryRow(tx, `SELECT sender_key,sender_signing,sender_user,sender_device,olm_kind,room_id FROM matrixrtc_olm_room_inbox_receipt
			WHERE account_id=$1 AND ciphertext_hash=$2`, i.accountID, hash[:]).Scan(&savedSender, &savedSigning, &savedUser, &savedDevice, &savedKind, &savedRoom)
		if e == nil {
			// A re-delivered ciphertext can arrive in a different SSS page.
			// The crypto receipt (not the pagination record) deduplicates it.
			if savedSender != wire.Content.SenderKey.String() || savedSigning != signing.String() || savedUser != dev.User || savedDevice != dev.Device || savedKind != *msg.Type || savedRoom != string(permit.Room) || !active() {
				return ErrRoomKeyInbox
			}
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return ErrRoomKeyInbox
		}
		cs := i.store()
		// An SDK-only replay record without a complete application receipt
		// is an ambiguous prior delivery, never permission to acknowledge.
		if seen, e := cs.GetOlmHash(tx, hash); e != nil || !seen.IsZero() {
			return ErrRoomKeyInbox
		}
		account, e := i.account(tx, cs)
		if e != nil {
			return e
		}
		session, plain, isNew, e := decryptRoomKey(tx, cs, account, wire.Content.SenderKey, *msg.Type, msg.Body)
		if e != nil {
			return e
		}
		defer clear(plain)
		var decoded authorizedRoomKey
		if strictjson.Decode(plain, &decoded, false) != nil || decoded.Sender != wire.Sender || string(decoded.Recipient) != i.pin.User ||
			!wireKey(decoded.RecipientKeys.Ed25519.String(), i.pin.Signing) || decoded.Keys.Ed25519 != signing {
			return ErrRoomKeyInbox
		}
		if embedded := decoded.EmbeddedDevice; embedded != nil {
			if embedded.User != decoded.Sender || string(embedded.Device) != dev.Device ||
				embedded.Keys["ed25519:"+dev.Device] != signing.String() ||
				embedded.Keys["curve25519:"+dev.Device] != wire.Content.SenderKey.String() {
				return ErrRoomKeyInbox
			}
		}
		switch decoded.Kind {
		case "m.rtc.encryption_key", "io.element.call.encryption_keys":
			if permit.Media == nil {
				// A genuine early key can precede completion of local call
				// admission. Do not advance the ratchet or durable cursor.
				// Only a matching room and bounded event qualifies
				// for durable ciphertext deferral. Replay requires
				// the exact authorized media scope and a fresh proof.
				if !mediakey.PendingEnvelopeValid(string(permit.Room), dev.User, dev.Device, decoded.Kind, decoded.Content) {
					return ErrInboxEventUnsupported
				}
				return ErrMediaRoutePending
			}
			stage, e = i.stageMedia(permit.Media, string(permit.Room), dev.User, dev.Device, decoded.Kind, hash, decoded.Content)
			if e != nil {
				return e
			}
			media = mediaReceipt{generation: hex.EncodeToString(stage.permit.Generation[:]), found: true}
		case event.ToDeviceRoomKey.Type:
			var rk event.RoomKeyEventContent
			if len(decoded.Content) > 8192 || strictjson.Decode(decoded.Content, &rk, false) != nil ||
				rk.RoomID != permit.Room || rk.Algorithm != id.AlgorithmMegolmV1 ||
				rk.SessionID == "" || len(rk.SessionID) > 128 || rk.SessionKey == "" || len(rk.SessionKey) > 4096 ||
				rk.SharedHistory != nil && *rk.SharedHistory || rk.IsScheduled || rk.MaxAge < 0 || rk.MaxMessages < 0 {
				return ErrRoomKeyInbox
			}
			if !active() {
				return ErrRoomKeyInbox
			}
			if e = storeVerifiedRoomKey(tx, cs, permit, wire.Sender, wire.Content.SenderKey, signing, rk); e != nil {
				return e
			}
		default:
			return ErrInboxEventUnsupported
		}
		if !active() {
			return ErrRoomKeyInbox
		}
		if isNew {
			if e = account.Internal.RemoveOneTimeKeys(session.Internal); e != nil {
				return ErrRoomKeyInbox
			}
			if e = cs.PutAccount(tx, account); e != nil {
				return ErrRoomKeyInbox
			}
			if e = cs.AddSession(tx, wire.Content.SenderKey, session); e != nil {
				return ErrRoomKeyInbox
			}
		} else if e = cs.UpdateSession(tx, wire.Content.SenderKey, session); e != nil {
			return ErrRoomKeyInbox
		}
		// Commit ratchet, one-time key, Megolm session and replay receipt in
		// the very same SQL transaction. No store error is reduced to a log.
		if e = cs.PutOlmHash(tx, hash, time.Now()); e != nil {
			return ErrRoomKeyInbox
		}
		if stage != nil {
			if _, e = i.db.Exec(tx, `INSERT INTO matrixrtc_olm_media_inbox_receipt
				(account_id,ciphertext_hash,sender_key,sender_signing,sender_user,sender_device,olm_kind,room_id,delivery_receipt,generation,installed_or_retired)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, i.accountID, hash[:], wire.Content.SenderKey, signing, dev.User, dev.Device,
				*msg.Type, permit.Room, receipt, media.generation, false); e != nil {
				return ErrMediaReceiptUnsettled
			}
		} else {
			if _, e = i.db.Exec(tx, `INSERT INTO matrixrtc_olm_room_inbox_receipt
			(account_id,ciphertext_hash,sender_key,sender_signing,sender_user,sender_device,olm_kind,room_id,delivery_receipt)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`, i.accountID, hash[:], wire.Content.SenderKey, signing, dev.User, dev.Device, *msg.Type, permit.Room, receipt); e != nil {
				return ErrRoomKeyInbox
			}
		}
		if !active() {
			return ErrRoomKeyInbox
		}
		return nil
	})
	if err != nil {
		return errors.Join(ErrRoomKeyInbox, err)
	}
	if stage != nil {
		i.staged = stage
	}
	if media.found {
		return i.finalizeMedia(ctx, hash, media, active)
	}
	if !active() {
		return ErrRoomKeyInbox
	}
	return nil
}

func decryptRoomKey(ctx context.Context, store *crypto.SQLCryptoStore, account *crypto.OlmAccount, sender id.Curve25519, kind id.OlmMsgType, body string) (*crypto.OlmSession, []byte, bool, error) {
	sessions, err := store.GetSessions(ctx, sender)
	if err != nil || len(sessions) > 2*crypto.MaxOlmSessionsPerDevice {
		return nil, nil, false, ErrRoomKeyInbox
	}
	for _, s := range sessions {
		if kind == id.OlmMsgTypePreKey {
			match, e := s.Internal.MatchesInboundSessionFrom(string(sender), body)
			if e != nil {
				return nil, nil, false, ErrRoomKeyInbox
			}
			if !match {
				continue
			}
		}
		plain, e := s.Decrypt(body, kind)
		if e == nil {
			return s, plain, false, nil
		}
		if kind == id.OlmMsgTypePreKey {
			return nil, nil, false, ErrRoomKeyInbox
		}
	}
	if kind != id.OlmMsgTypePreKey {
		return nil, nil, false, ErrRoomKeyInbox
	}
	s, e := account.NewInboundSessionFrom(sender, body)
	if e != nil {
		return nil, nil, false, ErrRoomKeyInbox
	}
	plain, e := s.Decrypt(body, kind)
	if e != nil {
		return nil, nil, false, ErrRoomKeyInbox
	}
	return s, plain, true, nil
}

func storeVerifiedRoomKey(ctx context.Context, cs *crypto.SQLCryptoStore, p RoomKeyPermit, sender id.UserID, curve id.Curve25519, sign id.Ed25519, rk event.RoomKeyEventContent) error {
	age, max := p.MaxAge, p.MaxMessages
	if age == 0 {
		age = defaultInboxMaxAge
	}
	if max == 0 {
		max = 100
	}
	// Sender constraints may shorten, not extend, local expiry. Keep all
	// arithmetic within the already bounded local policy.
	if rk.MaxAge > 0 && rk.MaxAge < age.Milliseconds() {
		age = time.Duration(rk.MaxAge) * time.Millisecond
	}
	if rk.MaxMessages > 0 && rk.MaxMessages < max {
		max = rk.MaxMessages
	}
	nonHistory := false
	group, e := crypto.NewInboundGroupSession(curve, sign, rk.RoomID, rk.SessionKey, age, max, &nonHistory, false)
	if e != nil || group.ID() != rk.SessionID {
		return ErrRoomKeyInbox
	}
	group.SourceUser = sender
	existing, e := cs.GetGroupSession(ctx, rk.RoomID, rk.SessionID)
	if e != nil {
		return ErrRoomKeyInbox
	}
	if existing != nil {
		if existing.SenderKey != curve || existing.SigningKey != sign || existing.SourceUser != sender || existing.KeySource != id.KeySourceDirect {
			return ErrRoomKeyInbox
		}
		// Duplicate/earlier session indexes must not extend retention or
		// overwrite the valid independent existing key.
		if existing.Internal.FirstKnownIndex() <= group.Internal.FirstKnownIndex() {
			return nil
		}
		group.ReceivedAt = existing.ReceivedAt
		group.MaxAge = min(group.MaxAge, existing.MaxAge)
		group.MaxMessages = min(group.MaxMessages, existing.MaxMessages)
	}
	if e = cs.PutGroupSession(ctx, group); e != nil {
		return ErrRoomKeyInbox
	}
	return nil
}
