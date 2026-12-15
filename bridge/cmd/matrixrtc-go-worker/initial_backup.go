//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func checkInitialRecoveryReadback(ctx context.Context, lane *focus.DeviceProvisioning, draft prepared.InitialKeyDraft) error {
	if lane == nil || draft.Validate(lane.Identity()) != nil {
		return errInitialKeyWrite
	}
	for _, item := range []bootstrapRecoveryItem{
		{"storage-metadata", focus.InitialStorageMetadata, draft.KeyID, draft.Metadata},
		{"master-secret", focus.InitialMasterSecret, "", draft.Secrets[event.AccountDataCrossSigningMaster.Type]},
		{"self-signing-secret", focus.InitialSelfSigningSecret, "", draft.Secrets[event.AccountDataCrossSigningSelf.Type]},
		{"user-signing-secret", focus.InitialUserSigningSecret, "", draft.Secrets[event.AccountDataCrossSigningUser.Type]},
		{"selector", focus.InitialDefaultStorageKey, "", map[string]string{"key": draft.KeyID}},
	} {
		want, e := canonicaljson.Marshal(item.body)
		if e != nil {
			return errInitialKeyWrite
		}
		read, absent, e := lane.ReadInitialRecoveryDocument(ctx, item.kind, item.readKey)
		exact, parse := canonicaljson.CanonicalJSON(read)
		clear(read)
		if e != nil || absent || parse != nil || !bytes.Equal(want, exact) {
			return errInitialKeyWrite
		}
	}
	return nil
}

func completeInitialBackup(ctx context.Context, folder string, lane *focus.DeviceProvisioning, draft prepared.InitialKeyDraft, pin prepared.Pin, live func() bool) error {
	who := lane.Identity()
	authData, e := draft.InitialBackupDocument(who, pin)
	if e != nil {
		return e
	}
	body, e := canonicaljson.Marshal(authData)
	if e != nil {
		return e
	}
	master := id.Ed25519(base64.RawStdEncoding.EncodeToString(pin.Master[:]))
	backupKey := id.Ed25519(draft.BackupPublic)
	pinFile := filepath.Join(folder, "backup-version.ready")
	linked := id.KeyBackupVersion("")
	if !absentFile(pinFile) {
		raw, e := readPrivateFile(pinFile, 128)
		if e != nil {
			return e
		}
		linked = id.KeyBackupVersion(strings.TrimSpace(string(raw)))
		if linked == "" {
			return errInitialKeyWrite
		}
	}
	observe := func(task context.Context) (initialKeyObservation, error) {
		data, absent, e := lane.ReadInitialBackupVersion(task)
		defer clear(data)
		if e != nil {
			return initialKeyUncertain, e
		}
		if absent {
			if linked != "" || lane.VerifyNoInitialBackup(task) != nil {
				return initialKeyUncertain, errInitialKeyWrite
			}
			return initialKeyMissing, nil
		}
		version, e := draft.MatchInitialBackupVersion(who, pin, data)
		if e != nil || linked != "" && version != linked {
			return initialKeyUncertain, errInitialKeyWrite
		}
		linked = version
		return initialKeyExact, nil
	}
	if e = guardedInitialKeyWrite(ctx, folder, who, "backup-version", body, observe,
		func(task context.Context, v []byte) error {
			return lane.CreateGuardedInitialBackup(task, master, backupKey, v)
		}, live); e != nil {
		return e
	}
	if linked == "" {
		return errInitialKeyWrite
	}
	for _, item := range []bootstrapRecoveryItem{
		{"backup-secret", focus.InitialBackupSecret, "", draft.BackupSecret},
		{"backup-enabled", focus.InitialBackupEnabled, "", map[string]bool{"enabled": true}},
		{"backup-compatibility", focus.InitialBackupCompatibility, "", map[string]bool{"disabled": false}},
	} {
		want, e := canonicaljson.Marshal(item.body)
		if e != nil {
			return e
		}
		if e = guardedInitialKeyWrite(ctx, folder, who, item.step, want, func(task context.Context) (initialKeyObservation, error) {
			version, e := observe(task)
			if e != nil || version != initialKeyExact {
				return initialKeyUncertain, errInitialKeyWrite
			}
			raw, absent, e := lane.ReadInitialRecoveryDocument(task, item.kind, "")
			if e != nil {
				return initialKeyUncertain, e
			}
			if absent {
				return initialKeyMissing, nil
			}
			got, e := canonicaljson.CanonicalJSON(raw)
			if e != nil || !bytes.Equal(want, got) {
				return initialKeyUncertain, errInitialKeyWrite
			}
			return initialKeyExact, nil
		}, func(task context.Context, payload []byte) error {
			return lane.WriteGuardedInitialRecoveryDocument(task, item.kind, draft.KeyID, json.RawMessage(payload))
		}, live); e != nil {
			return e
		}
	}
	if absentFile(pinFile) {
		if !live() || durablePrivateCreate(pinFile, []byte(string(linked)+"\n")) != nil {
			return errInitialKeyWrite
		}
	}
	return nil
}

func initialBackupVersionPin(state, user string) (id.KeyBackupVersion, error) {
	hash := sha256.Sum256([]byte(user))
	b, e := readPrivateFile(filepath.Join(state, "initial-ghost-keys", hex.EncodeToString(hash[:]), "backup-version.ready"), 128)
	if e != nil {
		return "", e
	}
	version := id.KeyBackupVersion(strings.TrimSpace(string(b)))
	if version == "" || len(version) > 64 || version == "*" {
		return "", errInitialKeyWrite
	}
	return version, nil
}

// verifyInitialBackupReadOnly never repairs a previously ready account. A
// lost/replaced version or altered secret reports an unavailable profile.
func verifyInitialBackupReadOnly(ctx context.Context, lane *focus.DeviceProvisioning, draft prepared.InitialKeyDraft, pin prepared.Pin, wantVersion id.KeyBackupVersion) error {
	data, absent, e := lane.ReadInitialBackupVersion(ctx)
	defer clear(data)
	if e != nil || absent {
		return errInitialKeyWrite
	}
	if found, e := draft.MatchInitialBackupVersion(lane.Identity(), pin, data); e != nil || found != wantVersion {
		return errInitialKeyWrite
	}
	for _, item := range []bootstrapRecoveryItem{
		{"backup-secret", focus.InitialBackupSecret, "", draft.BackupSecret},
		{"backup-enabled", focus.InitialBackupEnabled, "", map[string]bool{"enabled": true}},
		{"backup-compatibility", focus.InitialBackupCompatibility, "", map[string]bool{"disabled": false}},
	} {
		want, e := canonicaljson.Marshal(item.body)
		if e != nil {
			return e
		}
		raw, absent, e := lane.ReadInitialRecoveryDocument(ctx, item.kind, "")
		if e != nil || absent {
			return errInitialKeyWrite
		}
		got, e := canonicaljson.CanonicalJSON(raw)
		clear(raw)
		if e != nil || !bytes.Equal(want, got) {
			return errInitialKeyWrite
		}
	}
	return nil
}
