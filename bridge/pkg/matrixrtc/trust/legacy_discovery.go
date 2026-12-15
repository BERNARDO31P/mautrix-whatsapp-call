package trust

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"time"
)

// LegacyPublicReadError distinguishes failures without retaining SQLite error
// strings, key bytes, paths, identities, or untrusted content.
type LegacyPublicReadError string

func (e LegacyPublicReadError) Error() string { return string(e) }
func (e LegacyPublicReadError) Unwrap() error { return ErrUntrusted }

// legacyPublicRead opens a bounded public-record query. It never returns
// the store cipher or any unrelated records.
func legacyPublicRead(ctx context.Context, db *sql.DB, passphrase []byte, use func(context.Context, *sql.Tx, []byte) error) error {
	if ctx == nil || ctx.Err() != nil || db == nil || len(passphrase) < 1 || len(passphrase) > 4096 || use == nil {
		return ErrUntrusted
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	tx, e := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		return LegacyPublicReadError("could not open a read-only native SQLite transaction")
	}
	defer tx.Rollback()
	var cipher, version []byte
	if tx.QueryRowContext(ctx, "SELECT value FROM kv WHERE key='version' AND length(value)=1").Scan(&version) != nil {
		return LegacyPublicReadError("could not read the native crypto store schema metadata")
	}
	if !bytes.Equal(version, []byte{19}) {
		return LegacyPublicReadError("the native crypto store schema version is not supported")
	}
	if tx.QueryRowContext(ctx, "SELECT value FROM kv WHERE key='cipher' AND length(value)<=2048").Scan(&cipher) != nil {
		return LegacyPublicReadError("could not read the native crypto store cipher metadata")
	}
	keys, e := legacyStoreCipher(cipher, passphrase)
	if e != nil {
		return LegacyPublicReadError("the passphrase did not open the supported native crypto store cipher")
	}
	defer clear(keys)
	if ctx.Err() != nil {
		return LegacyPublicReadError("the native public-record query timed out")
	}
	if e = use(ctx, tx, keys); e != nil {
		if safe, ok := e.(LegacyPublicReadError); ok {
			return safe
		}
		return LegacyPublicReadError("the native public crypto record could not be read")
	}
	if ctx.Err() != nil {
		return LegacyPublicReadError("the native public-record query timed out")
	}
	return nil
}

// LegacyPublicDeviceIDs inventories known public devices of a single already
// selected caller. It ignores local trust until ReadLegacyPublicPin checks
// the exact candidate; neither a returned id nor a present row is approval.
func LegacyPublicDeviceIDs(ctx context.Context, db *sql.DB, passphrase []byte, user string) ([]string, error) {
	if len(user) < 3 || len(user) > 512 || user[0] != '@' {
		return nil, ErrUntrusted
	}
	var devices []string
	e := legacyPublicRead(ctx, db, passphrase, func(ctx context.Context, tx *sql.Tx, keys []byte) error {
		rows, e := tx.QueryContext(ctx, "SELECT CASE WHEN length(data)<=32768 THEN data END FROM device WHERE user_id=?1 LIMIT 65",
			legacyKeyHash(keys[32:], "device", user))
		if e != nil {
			return LegacyPublicReadError("could not query the cached public device table")
		}
		defer rows.Close()
		seen := map[string]bool{}
		for rows.Next() {
			var encrypted []byte
			if rows.Scan(&encrypted) != nil || len(devices) >= 64 {
				return LegacyPublicReadError("cached public device rows exceed the supported scope or size")
			}
			raw, e := legacyTrustDecrypt(keys[:32], encrypted)
			if e != nil {
				return LegacyPublicReadError("could not decrypt a cached public device row")
			}
			fields, e := rawMPFields(raw, 16)
			clear(raw)
			if e != nil {
				return LegacyPublicReadError("cached public device record has an unsupported encoding")
			}
			// Decode only the public keys record. The precise cryptographic
			// verification and latch checks run separately for every id.
			pub, e := mpPublicJSON(fields["device_keys"])
			var k deviceKeys
			if e != nil || json.Unmarshal(pub, &k) != nil || k.User != user || k.Device == "" || len(k.Device) > 255 || k.Device == "*" || seen[k.Device] {
				return LegacyPublicReadError("cached public device row failed its identity checks")
			}
			seen[k.Device] = true
			devices = append(devices, k.Device)
		}
		return rows.Err()
	})
	if e != nil {
		return nil, e
	}
	slices.Sort(devices)
	return devices, nil
}

// LegacyOwnProfileMaster proves an existing ghost's verified public master
// from the pinned store and the exact original cross-signed device. It reads
// neither the account row nor any private cross-signing key.
func LegacyOwnProfileMaster(ctx context.Context, db *sql.DB, passphrase []byte, ghost, device string) (string, error) {
	if len(ghost) < 3 || len(ghost) > 512 || ghost[0] != '@' || device == "" || len(device) > 255 || device == "*" {
		return "", ErrUntrusted
	}
	var master string
	e := legacyPublicRead(ctx, db, passphrase, func(ctx context.Context, tx *sql.Tx, keys []byte) error {
		var row []byte
		if tx.QueryRowContext(ctx, "SELECT data FROM identity WHERE user_id=?1 AND length(data)<=32768", legacyKeyHash(keys[32:], "identity", ghost)).Scan(&row) != nil {
			return ErrUntrusted
		}
		raw, e := legacyTrustDecrypt(keys[:32], row)
		if e != nil {
			return ErrUntrusted
		}
		defer clear(raw)
		top, e := rawMPFields(raw, 1)
		if e != nil {
			return ErrUntrusted
		}
		fields, e := rawMPFields(top["Own"], 8)
		if e != nil {
			return ErrUntrusted
		}
		var owner, state string
		if !mpInto(fields["user_id"], &owner) || owner != ghost || !mpInto(fields["verified"], &state) || state != "Verified" {
			return ErrUntrusted
		}
		root, e1 := mpPublicJSON(fields["master_key"])
		self, e2 := mpPublicJSON(fields["self_signing_key"])
		a, ok1 := crossKeyID(root, ghost, "master")
		b, ok2 := crossKeyID(self, ghost, "self_signing")
		if e1 != nil || e2 != nil || !ok1 || !ok2 || !verify(self, ghost, a, a) {
			return ErrUntrusted
		}
		if tx.QueryRowContext(ctx, "SELECT data FROM device WHERE user_id=?1 AND device_id=?2 AND length(data)<=32768",
			legacyKeyHash(keys[32:], "device", ghost), legacyKeyHash(keys[32:], "device", device)).Scan(&row) != nil {
			return ErrUntrusted
		}
		rawDevice, e := legacyTrustDecrypt(keys[:32], row)
		if e != nil {
			return ErrUntrusted
		}
		defer clear(rawDevice)
		_, public, e := legacyPublicDevice(rawDevice, ghost, device)
		if e != nil || !verify(public, ghost, b, b) {
			return ErrUntrusted
		}
		master = a
		return nil
	})
	if e != nil {
		return "", e
	}
	return master, nil
}
