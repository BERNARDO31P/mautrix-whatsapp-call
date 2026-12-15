//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/canonicaljson"
)

type roomBackupIntent struct {
	Version   int                       `json:"version"`
	Binding   focus.DeviceInboxIdentity `json:"device"`
	Room      string                    `json:"room"`
	Session   string                    `json:"session"`
	Backup    string                    `json:"backup"`
	Encrypted json.RawMessage           `json:"encrypted_request"`
}

// deliverScopedRoomBackup transmits one already-authorized Megolm signalling
// session only. The ciphertext (not plaintext keys) is persisted before the
// first write; now-missing or altered data after an ambiguous write never
// sends an extra request. It never enumerates a device's sessions.
func deliverScopedRoomBackup(ctx context.Context, journal string, lane *focus.DeviceProvisioning, authority prepared.RoomBackupAuthority,
	grant prepared.RoomBackupGrant, session *crypto.InboundGroupSession, live func() bool) error {
	if ctx == nil || ctx.Err() != nil || lane == nil || grant.Owner.User != lane.Identity().User || grant.Owner.Device != lane.Identity().Device ||
		grant.Current == nil || live == nil || !live() || !grant.Current() || privateDir(journal, false) != nil {
		return prepared.ErrRoomBackupScope
	}
	current := func() bool { return ctx.Err() == nil && live() && grant.Current() }
	fresh := func(task context.Context) (prepared.VerifiedRoomBackupTarget, error) {
		snapshot, absent, e := lane.ReadInitialBackupVersion(task)
		defer clear(snapshot)
		if e != nil || absent || !current() {
			return prepared.VerifiedRoomBackupTarget{}, prepared.ErrRoomBackupScope
		}
		return authority.Observe(lane.Identity(), grant.Owner, snapshot)
	}
	target, e := fresh(ctx)
	if e != nil {
		return e
	}
	who := lane.Identity()
	binding := roomBackupIntent{Version: 1, Binding: who, Room: grant.Room.String(), Session: grant.Session.String(), Backup: string(target.Version())}
	tag := sha256.Sum256([]byte(who.User + "\x00" + who.Device + "\x00" + binding.Room + "\x00" + binding.Session + "\x00" + binding.Backup))
	path := filepath.Join(journal, hex.EncodeToString(tag[:])+".json")
	observe := func(expected []byte) (bool, bool) {
		t, e := fresh(ctx)
		if e != nil || t.Version() != target.Version() {
			return false, false
		}
		remote, missing, e := lane.ReadScopedMegolmBackupSession(ctx, binding.Room, binding.Session, binding.Backup, current)
		defer clear(remote)
		if e != nil || !current() {
			return false, false
		}
		if missing {
			return false, true
		}
		result, e := canonicaljson.CanonicalJSON(remote)
		return e == nil && bytes.Equal(result, expected), false
	}
	if !absentFile(path) {
		raw, e := readPrivateFile(path, 16<<10)
		if e != nil {
			return prepared.ErrRoomBackupScope
		}
		defer clear(raw)
		var saved roomBackupIntent
		if strictjson.Decode(raw, &saved, true) != nil || len(saved.Encrypted) == 0 ||
			saved.Version != binding.Version || saved.Binding != binding.Binding || saved.Room != binding.Room ||
			saved.Session != binding.Session || saved.Backup != binding.Backup {
			return prepared.ErrRoomBackupScope
		}
		if ok, _ := observe(saved.Encrypted); ok {
			return nil
		}
		return prepared.ErrRoomBackupScope
	}
	if _, missing := observe(nil); !missing {
		return prepared.ErrRoomBackupScope
	}
	encrypted, e := prepared.EncryptAuthorizedRoomBackup(target, grant, session)
	if e != nil {
		return e
	}
	want, e := canonicaljson.Marshal(encrypted)
	if e != nil {
		return e
	}
	binding.Encrypted = want
	raw, e := json.Marshal(binding)
	if e != nil || !current() || durablePrivateCreate(path, raw) != nil {
		return prepared.ErrRoomBackupScope
	}
	if _, missing := observe(want); !missing {
		return prepared.ErrRoomBackupScope
	}
	_ = lane.PutScopedMegolmBackupSession(ctx, binding.Room, binding.Session, binding.Backup, want, current)
	if ok, _ := observe(want); !ok {
		return prepared.ErrRoomBackupScope
	}
	return nil
}
