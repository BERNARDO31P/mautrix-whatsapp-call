package prepared

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
)

var ErrMediaReceiptUnsettled = errors.New("durable Olm media receipt is waiting for its exact call generation")

// MediaDeliveryPermit belongs to the call actor, not to the Olm plaintext.
// Generation is a random nonce assigned once to the active call epoch; it
// is never recovered merely by seeing the same room/user/device names.
type MediaDeliveryPermit struct {
	Generation [16]byte
	Binding    mediakey.Binding
	Sequence   uint64
	Scope      *mediakey.Scope
	// Current must be a local nonblocking generation check which cannot
	// reenter the crypto account owner or the media key scope.
	Current func() bool
}

type mediaReceipt struct {
	generation string
	done       bool
	found      bool
}

type stagedMedia struct {
	digest    [32]byte
	permit    MediaDeliveryPermit
	key       mediakey.Inbound
	installed bool
}

func createMediaReceiptTable(ctx context.Context, i *SQLRoomKeyInbox) error {
	_, e := i.db.Exec(ctx, `CREATE TABLE IF NOT EXISTS matrixrtc_olm_media_inbox_receipt (
		account_id TEXT NOT NULL, ciphertext_hash BYTEA NOT NULL,
		sender_key TEXT NOT NULL, sender_signing TEXT NOT NULL,
		sender_user TEXT NOT NULL, sender_device TEXT NOT NULL, olm_kind INTEGER NOT NULL,
		room_id TEXT NOT NULL, delivery_receipt TEXT NOT NULL, generation TEXT NOT NULL,
		installed_or_retired BOOLEAN NOT NULL,
		PRIMARY KEY (account_id, ciphertext_hash)
	)`)
	return e
}

func (i *SQLRoomKeyInbox) loadMediaReceipt(ctx context.Context, hash [32]byte, sender, signing, user, device, room string, kind int) (mediaReceipt, error) {
	var r mediaReceipt
	var s, k, u, d, x string
	var m int
	e := i.db.QueryRow(ctx, `SELECT sender_key,sender_signing,sender_user,sender_device,olm_kind,room_id,generation,installed_or_retired
		FROM matrixrtc_olm_media_inbox_receipt WHERE account_id=$1 AND ciphertext_hash=$2`, i.accountID, hash[:]).Scan(&s, &k, &u, &d, &m, &x, &r.generation, &r.done)
	if errors.Is(e, sql.ErrNoRows) {
		return r, nil
	}
	if e != nil || s != sender || k != signing || u != user || d != device || x != room || m != kind {
		return r, ErrMediaReceiptUnsettled
	}
	g, e := hex.DecodeString(r.generation)
	if e != nil || len(g) != 16 || [16]byte(g) == ([16]byte{}) {
		return r, ErrMediaReceiptUnsettled
	}
	r.found = true
	return r, nil
}

func (i *SQLRoomKeyInbox) stageMedia(permit *MediaDeliveryPermit, room, user, device, kind string, digest [32]byte, content []byte) (*stagedMedia, error) {
	if permit == nil || permit.Generation == ([16]byte{}) || permit.Current == nil || !permit.Current() ||
		permit.Binding.User != user || permit.Binding.Device != device || permit.Binding.Room != room ||
		permit.Scope == nil || !permit.Scope.MatchesLocalDevice(room, permit.Binding.Slot, i.pin.User, i.pin.Device) {
		return nil, ErrMediaReceiptUnsettled
	}
	if !permit.Scope.PeerCurrent(permit.Binding) {
		return nil, ErrMediaReceiptUnsettled
	}
	in, e := mediakey.DecodeInbound(permit.Binding, mediakey.Receipt{
		Sender: user, Device: device, Type: kind, JoinEpoch: permit.Binding.JoinEpoch, Sequence: permit.Sequence, Encrypted: true, Confirmed: true,
	}, content)
	if e != nil {
		return nil, errors.Join(ErrMediaReceiptUnsettled, e)
	}
	// The owning journal is serialized: it may retry or settle the one
	// pending ciphertext, but not skip it in favor of a later one.
	if i.staged != nil && i.staged.digest != digest {
		in.Clear()
		return nil, ErrMediaReceiptUnsettled
	}
	return &stagedMedia{digest: digest, permit: *permit, key: in}, nil
}

// finalizeMedia may acknowledge only actual in-memory installation or
// independently proven irreversible retirement of the exact epoch. Nothing
// in the SQL row carries key material. A restart cannot reinterpret an old
// pending delivery in a new call.
func (i *SQLRoomKeyInbox) finalizeMedia(ctx context.Context, digest [32]byte, r mediaReceipt, active func() bool) error {
	if !r.found || !active() {
		return ErrMediaReceiptUnsettled
	}
	clearStaged := func() {
		if i.staged != nil && i.staged.digest == digest {
			i.staged.key.Clear()
			i.staged = nil
		}
	}
	if r.done {
		clearStaged()
		return nil
	}
	raw, e := hex.DecodeString(r.generation)
	if e != nil || len(raw) != 16 {
		return ErrMediaReceiptUnsettled
	}
	epoch := [16]byte(raw)
	retired := func() bool { return i.retired != nil && i.retired(epoch) }
	s := i.staged
	if s != nil && s.digest == digest && s.permit.Generation == epoch && !s.installed {
		current := func() bool { return active() && s.permit.Current() }
		if current() {
			_, e = s.permit.Scope.InstallInboundIfCurrent(s.key, current)
			if e == nil {
				s.installed = true
				s.key.Clear()
			}
		}
	}
	if !(s != nil && s.digest == digest && s.permit.Generation == epoch && s.installed) && !retired() {
		return ErrMediaReceiptUnsettled
	}
	if !active() {
		return ErrMediaReceiptUnsettled
	}
	result, e := i.db.Exec(ctx, `UPDATE matrixrtc_olm_media_inbox_receipt SET installed_or_retired=$1
		WHERE account_id=$2 AND ciphertext_hash=$3 AND generation=$4`, true, i.accountID, digest[:], r.generation)
	if e != nil {
		return ErrMediaReceiptUnsettled
	}
	n, e := result.RowsAffected()
	if e != nil || n != 1 || !active() {
		return ErrMediaReceiptUnsettled
	}
	clearStaged()
	return nil
}
