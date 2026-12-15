//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

type migrationBackupRecord struct {
	Version int                                  `json:"version"`
	Home    string                               `json:"homeserver"`
	Owner   prepared.Pin                         `json:"owner"`
	Absent  bool                                 `json:"absent"`
	Binding *prepared.RecoveredRoomBackupBinding `json:"binding,omitempty"`
}

func storeMigratedBackupBinding(ctx context.Context, dir string, m *prepared.GoDeviceProfile, auth *focus.Authorization, cred prepared.RecoveryCredential) error {
	if privateDir(dir, false) != nil || m == nil || !m.Live() || auth == nil {
		return errConfig
	}
	pin := m.Pin()
	lane, e := auth.OpenDeviceProvisioning(ctx, pin.User, pin.Device, m.Live)
	if e != nil {
		return e
	}
	authority, present, e := m.VerifyExistingBackupRecovery(ctx, cred)
	if e != nil {
		return e
	}
	result := migrationBackupRecord{Version: 1, Home: lane.Identity().Homeserver, Owner: pin, Absent: !present}
	if present {
		b, e := authority.RecoveredBinding(lane.Identity())
		if e != nil {
			return e
		}
		result.Binding = &b
	}
	output := filepath.Join(dir, "verified-backup.json")
	body, e := json.Marshal(result)
	if e != nil {
		return e
	}
	if !absentFile(output) {
		old, e := readPrivateFile(output, 16<<10)
		if e != nil || !bytes.Equal(old, body) {
			return errConfig
		}
		return nil
	}
	return durablePrivateCreate(output, body)
}

func migratedBackupBinding(ctx context.Context, dir string, lane *focus.DeviceProvisioning, pin prepared.Pin) (prepared.RoomBackupAuthority, bool, error) {
	var none prepared.RoomBackupAuthority
	if ctx == nil || ctx.Err() != nil || lane == nil || privateDir(dir, false) != nil {
		return none, false, errConfig
	}
	data, e := readPrivateFile(filepath.Join(dir, "verified-backup.json"), 16<<10)
	if e != nil {
		return none, false, e
	}
	defer clear(data)
	who := lane.Identity()
	var record migrationBackupRecord
	if strictjson.Decode(data, &record, true) != nil || record.Version != 1 || record.Home != who.Homeserver || record.Owner != pin ||
		record.Absent != (record.Binding == nil) {
		return none, false, errConfig
	}
	latest, absent, e := lane.ReadInitialBackupVersion(ctx)
	defer clear(latest)
	if e != nil || absent != record.Absent {
		return none, false, errConfig
	}
	if absent {
		return none, false, nil
	}
	authority, e := prepared.OpenRecoveredRoomBackup(*record.Binding, who, pin, latest)
	if e != nil {
		return none, false, e
	}
	return authority, true, nil
}
