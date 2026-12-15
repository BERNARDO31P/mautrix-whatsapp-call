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
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/event"
)

type bootstrapRecoveryItem struct {
	step    string
	kind    focus.InitialRecoveryDocument
	readKey string
	body    any
}

// publishInitialRecovery is entered only under the lease for this exclusively
// reserved ghost. It verifies a previously saved local draft before writing
// metadata or encrypted secrets. The selector is unavailable until the
// caller supplies the already-durable, exact new Olm identity.
func publishInitialRecovery(ctx context.Context, stateDir string, lane *focus.DeviceProvisioning, lease *stateLease, pin *prepared.Pin) error {
	if ctx == nil || ctx.Err() != nil || lane == nil || !lease.Live() ||
		lane.VerifyInitialSoleDevice(ctx) != nil || lane.VerifyNoInitialBackup(ctx) != nil {
		return errInitialKeyWrite
	}
	who := lane.Identity()
	draft, err := initialDraftWithLease(ctx, stateDir, who, lease, nil)
	if err != nil {
		return err
	}
	signingState := func(task context.Context) bool {
		if pin == nil {
			return lane.VerifyNoInitialSigningRoots(task) == nil
		}
		keys, e := lane.OwnKeys(task)
		defer clear(keys)
		return e == nil && draft.ConfirmInitialSigningDocuments(who, *pin, keys) == nil
	}
	if !signingState(ctx) {
		return errInitialKeyWrite
	}
	root := sha256.Sum256([]byte(who.User))
	private := filepath.Join(stateDir, "initial-ghost-keys", hex.EncodeToString(root[:]))
	if privateDir(private, true) != nil {
		return errInitialKeyWrite
	}
	items := []bootstrapRecoveryItem{
		{"storage-metadata", focus.InitialStorageMetadata, draft.KeyID, draft.Metadata},
		{"master-secret", focus.InitialMasterSecret, "", draft.Secrets[event.AccountDataCrossSigningMaster.Type]},
		{"self-signing-secret", focus.InitialSelfSigningSecret, "", draft.Secrets[event.AccountDataCrossSigningSelf.Type]},
		{"user-signing-secret", focus.InitialUserSigningSecret, "", draft.Secrets[event.AccountDataCrossSigningUser.Type]},
	}
	selector := bootstrapRecoveryItem{"storage-selector", focus.InitialDefaultStorageKey, "", map[string]string{"key": draft.KeyID}}
	current := func() bool { return ctx.Err() == nil && lease.Live() }
	observe := func(task context.Context, item bootstrapRecoveryItem, want []byte) (initialKeyObservation, error) {
		got, absent, err := lane.ReadInitialRecoveryDocument(task, item.kind, item.readKey)
		defer clear(got)
		if err != nil {
			return initialKeyUncertain, err
		}
		if absent {
			return initialKeyMissing, nil
		}
		exact, err := canonicaljson.CanonicalJSON(got)
		if err != nil || !bytes.Equal(exact, want) {
			return initialKeyUncertain, err
		}
		return initialKeyExact, nil
	}
	selectorBody, err := canonicaljson.Marshal(selector.body)
	if err != nil {
		return errInitialKeyWrite
	}
	alreadySelected, err := observe(ctx, selector, selectorBody)
	if err != nil || alreadySelected == initialKeyUncertain || pin == nil && alreadySelected != initialKeyMissing {
		return errInitialKeyWrite
	}
	save := func(item bootstrapRecoveryItem, before func(context.Context) bool) error {
		payload, err := canonicaljson.Marshal(item.body)
		if err != nil {
			return errInitialKeyWrite
		}
		defer clear(payload)
		return guardedInitialKeyWrite(ctx, private, who, item.step, payload,
			func(task context.Context) (initialKeyObservation, error) {
				if before != nil && !before(task) {
					return initialKeyUncertain, errInitialKeyWrite
				}
				return observe(task, item, payload)
			},
			func(task context.Context, safe []byte) error {
				return lane.WriteGuardedInitialRecoveryDocument(task, item.kind, draft.KeyID, json.RawMessage(safe))
			}, current)
	}
	// Do not allow a missing item to be written with an already selected
	// store. It must be exact and reconciled from the prior private intent.
	withoutChange := func(task context.Context) bool {
		then, err := observe(task, selector, selectorBody)
		return err == nil && then == alreadySelected && signingState(task)
	}
	for _, item := range items {
		check := withoutChange
		if alreadySelected == initialKeyExact {
			// Active selector means only reconciliation is appropriate.
			check = func(task context.Context) bool {
				want, e := canonicaljson.Marshal(item.body)
				if e != nil || !withoutChange(task) {
					return false
				}
				state, e := observe(task, item, want)
				return e == nil && state == initialKeyExact
			}
		}
		if err := save(item, check); err != nil {
			return err
		}
	}
	if pin == nil {
		return nil
	}
	complete := func(task context.Context) bool {
		if lane.VerifyInitialSoleDevice(task) != nil || lane.VerifyNoInitialBackup(task) != nil {
			return false
		}
		for _, item := range items {
			want, e := canonicaljson.Marshal(item.body)
			if e != nil {
				return false
			}
			rec, e := observe(task, item, want)
			if e != nil || rec != initialKeyExact {
				return false
			}
		}
		return signingState(task)
	}
	return save(selector, complete)
}
