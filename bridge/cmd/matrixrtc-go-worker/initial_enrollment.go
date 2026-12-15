//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"path/filepath"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// prepareInitialGoEnrollment provisions only an already-reserved, exclusive
// ghost login, under the Go state lease. There is no fallback to an existing
// user's appservice token or Rust account. The caller owns login issuance and
// explicit approval of the new identity before exposing it to the bridge.
func prepareInitialGoEnrollment(ctx context.Context, stateDir string, auth *focus.Authorization, lease *stateLease, c prepared.DedicatedGoEnrollment, targetOTKs int) (*prepared.GoDeviceProfile, error) {
	if ctx == nil || ctx.Err() != nil || auth == nil || !lease.Live() || c.Lease != lease ||
		!c.InitialOnly || c.FallbackDevice != "" || c.User == "" || c.Device == "" || targetOTKs < 1 || targetOTKs > 50 {
		return nil, errInitialKeyJournal
	}
	live := func() bool { return ctx.Err() == nil && lease.Live() }
	lane, e := auth.OpenDeviceProvisioning(ctx, c.User, c.Device, live)
	if e != nil || lane.VerifyInitialSoleDevice(ctx) != nil {
		return nil, errInitialKeyJournal
	}
	who := lane.Identity()
	draft, e := initialDraftWithLease(ctx, stateDir, who, lease, func() (prepared.InitialKeyDraft, error) {
		return prepared.PrepareInitialKeyDraft(ctx, lane)
	})
	if e != nil {
		return nil, e
	}
	enc := base64.RawStdEncoding
	master, e := enc.Strict().DecodeString(draft.Public[event.AccountDataCrossSigningMaster.Type])
	if e != nil || len(master) != 32 || c.ApprovedMaster != ([32]byte{}) && c.ApprovedMaster != ([32]byte(master)) {
		return nil, errInitialKeyJournal
	}
	c.ApprovedMaster = [32]byte(master)
	root := sha256.Sum256([]byte(who.User))
	private := filepath.Join(stateDir, "initial-ghost-keys", hex.EncodeToString(root[:]))
	if privateDir(private, true) != nil {
		return nil, errInitialKeyJournal
	}
	raw, e := lane.OwnKeys(ctx)
	if e != nil {
		return nil, e
	}
	pin, body, e := c.PrepareInitialOlmAccount(ctx, lane, draft, raw)
	clear(raw)
	if e != nil {
		return nil, e
	}
	defer clear(body)
	backupHeader, missingBackup, e := lane.ReadInitialBackupVersion(ctx)
	if e != nil {
		return nil, e
	}
	if !missingBackup {
		_, v := draft.MatchInitialBackupVersion(who, pin, backupHeader)
		clear(backupHeader)
		if v != nil || checkInitialRecoveryReadback(ctx, lane, draft) != nil {
			return nil, errInitialKeyWrite
		}
		raw, e := lane.OwnKeys(ctx)
		if e != nil {
			return nil, e
		}
		enrollment, e := draft.ConfirmInitialEnrollment(who, pin, raw)
		clear(raw)
		if e != nil {
			return nil, e
		}
		if e = completeInitialBackup(ctx, private, lane, draft, pin, live); e != nil {
			return nil, e
		}
		return prepared.FinalizeInitialDeviceProfile(ctx, auth, c, enrollment, targetOTKs)
	}
	clear(backupHeader)
	if lane.VerifyNoInitialBackup(ctx) != nil {
		return nil, errInitialKeyWrite
	}
	observeDevice := func(task context.Context) (initialKeyObservation, error) {
		raw, e := lane.OwnKeys(task)
		defer clear(raw)
		if e != nil {
			return initialKeyUncertain, e
		}
		state, e := prepared.InspectInitialOlmKeys(who, pin, raw)
		if e != nil {
			return initialKeyUncertain, e
		}
		if state == prepared.InitialOlmKeysExact {
			return initialKeyExact, nil
		}
		if state == prepared.InitialOlmKeysMissing && lane.VerifyInitialSoleDevice(task) == nil &&
			lane.VerifyNoInitialBackup(task) == nil && lane.InitialSigningRootsAbsentSnapshot(raw) {
			return initialKeyMissing, nil
		}
		return initialKeyUncertain, errInitialKeyWrite
	}
	if e = guardedInitialKeyWrite(ctx, private, who, "device-keys", body, observeDevice,
		func(task context.Context, b []byte) error { return lane.UploadNewDevicePublicKeys(task, b) }, live); e != nil {
		return nil, e
	}
	raw, e = lane.OwnKeys(ctx)
	if e != nil {
		return nil, e
	}
	doc, e := c.InitialOlmSigningDocuments(ctx, lane, draft, pin, raw)
	clear(raw)
	if e != nil {
		return nil, e
	}
	roots, e := canonicaljson.Marshal(doc)
	if e != nil {
		return nil, e
	}
	defer clear(roots)
	observeRoots := func(task context.Context) (initialKeyObservation, error) {
		raw, e := lane.OwnKeys(task)
		defer clear(raw)
		if e != nil {
			return initialKeyUncertain, e
		}
		if draft.ConfirmInitialSigningDocuments(who, pin, raw) == nil {
			return initialKeyExact, nil
		}
		exact, e := prepared.InspectInitialOlmKeys(who, pin, raw)
		if e == nil && exact == prepared.InitialOlmKeysExact && lane.InitialSigningRootsAbsentSnapshot(raw) &&
			lane.VerifyInitialSoleDevice(task) == nil && lane.VerifyNoInitialBackup(task) == nil {
			return initialKeyMissing, nil
		}
		return initialKeyUncertain, errInitialKeyWrite
	}
	before, e := observeRoots(ctx)
	if e != nil {
		return nil, e
	}
	if before == initialKeyMissing {
		if e = publishInitialRecovery(ctx, stateDir, lane, lease, nil); e != nil {
			return nil, e
		}
	}
	binding := focus.InitialSigningBinding{
		DeviceSigning:  id.Ed25519(enc.EncodeToString(pin.Signing[:])),
		DeviceIdentity: id.Curve25519(enc.EncodeToString(pin.Identity[:])),
		Master:         id.Ed25519(draft.Public[event.AccountDataCrossSigningMaster.Type]),
		SelfSigning:    id.Ed25519(draft.Public[event.AccountDataCrossSigningSelf.Type]),
		UserSigning:    id.Ed25519(draft.Public[event.AccountDataCrossSigningUser.Type]),
	}
	if e = guardedInitialKeyWrite(ctx, private, who, "cross-signing-public-keys", roots, observeRoots,
		func(task context.Context, b []byte) error {
			return lane.UploadGuardedInitialSigningKeys(task, binding, b)
		}, live); e != nil {
		return nil, e
	}
	if e = publishInitialRecovery(ctx, stateDir, lane, lease, &pin); e != nil {
		return nil, e
	}
	raw, e = lane.OwnKeys(ctx)
	if e != nil {
		return nil, e
	}
	signer, request, _, e := draft.InitialDeviceSignature(who, pin, raw)
	clear(raw)
	if e != nil {
		return nil, e
	}
	sig, e := canonicaljson.Marshal(request)
	if e != nil {
		return nil, e
	}
	defer clear(sig)
	observeSig := func(task context.Context) (initialKeyObservation, error) {
		raw, e := lane.OwnKeys(task)
		defer clear(raw)
		if e != nil {
			return initialKeyUncertain, e
		}
		s, _, visible, e := draft.InitialDeviceSignature(who, pin, raw)
		if e != nil || s != signer {
			return initialKeyUncertain, errInitialKeyWrite
		}
		if visible {
			return initialKeyExact, nil
		}
		if lane.VerifyInitialSoleDevice(task) != nil || lane.VerifyNoInitialBackup(task) != nil {
			return initialKeyUncertain, errInitialKeyWrite
		}
		return initialKeyMissing, nil
	}
	if e = guardedInitialKeyWrite(ctx, private, who, "device-signature", sig, observeSig, func(task context.Context, b []byte) error {
		var checked map[string]map[string]json.RawMessage
		if e := json.Unmarshal(b, &checked); e != nil {
			return e
		}
		return lane.UploadOwnDeviceSignature(task, signer, checked)
	}, live); e != nil {
		return nil, e
	}
	raw, e = lane.OwnKeys(ctx)
	if e != nil {
		return nil, e
	}
	enrollment, e := draft.ConfirmInitialEnrollment(who, pin, raw)
	clear(raw)
	if e != nil {
		return nil, e
	}
	if e = completeInitialBackup(ctx, private, lane, draft, pin, live); e != nil {
		return nil, e
	}
	return prepared.FinalizeInitialDeviceProfile(ctx, auth, c, enrollment, targetOTKs)
}
