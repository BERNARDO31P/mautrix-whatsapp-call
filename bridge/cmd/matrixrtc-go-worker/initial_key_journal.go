//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

var errInitialKeyJournal = errors.New("new ghost bootstrap journal is invalid or already belongs to another device")

// initialKeyJournal is intentionally separate from migrated-device issuance.
// Key on the Matrix user, not the device, so a changed or replaced device
// cannot silently create a second bootstrap root. This helper only builds or
// reopens an offline draft and performs no homeserver writes.
func initialKeyJournal(ctx context.Context, stateDir string, lane *focus.DeviceProvisioning) (prepared.InitialKeyDraft, error) {
	if ctx == nil || ctx.Err() != nil || lane == nil {
		return prepared.InitialKeyDraft{}, errInitialKeyJournal
	}
	return loadOrSaveInitialDraft(ctx, stateDir, lane.Identity(), func() (prepared.InitialKeyDraft, error) {
		return prepared.PrepareInitialKeyDraft(ctx, lane)
	})
}

func loadOrSaveInitialDraft(ctx context.Context, stateDir string, who focus.DeviceInboxIdentity, create func() (prepared.InitialKeyDraft, error)) (prepared.InitialKeyDraft, error) {
	none := prepared.InitialKeyDraft{}
	if ctx == nil || ctx.Err() != nil || who.User == "" || who.Homeserver == "" || who.Device == "" || create == nil {
		return none, errInitialKeyJournal
	}
	lease, e := openStateLease(stateDir)
	if e != nil {
		return none, e
	}
	defer lease.Close()
	return initialDraftWithLease(ctx, stateDir, who, lease, create)
}

func initialDraftWithLease(ctx context.Context, stateDir string, who focus.DeviceInboxIdentity, lease *stateLease, create func() (prepared.InitialKeyDraft, error)) (prepared.InitialKeyDraft, error) {
	none := prepared.InitialKeyDraft{}
	if ctx == nil || ctx.Err() != nil || !lease.Live() || who.User == "" || who.Homeserver == "" || who.Device == "" {
		return none, errInitialKeyJournal
	}
	parent := filepath.Join(stateDir, "initial-ghost-keys")
	if e := privateDir(parent, true); e != nil {
		return none, e
	}
	identity := sha256.Sum256([]byte(who.User))
	path := filepath.Join(parent, hex.EncodeToString(identity[:])+".json")
	read := func() (prepared.InitialKeyDraft, error) {
		raw, err := readPrivateFile(path, 16<<10)
		if err != nil {
			return none, errInitialKeyJournal
		}
		defer clear(raw)
		var draft prepared.InitialKeyDraft
		if strictjson.Decode(raw, &draft, true) != nil || draft.Validate(who) != nil || !lease.Live() || ctx.Err() != nil {
			return none, errInitialKeyJournal
		}
		return draft, nil
	}
	if _, e := os.Lstat(path); e == nil {
		// A partial or altered draft is not equivalent to an absent draft.
		return read()
	} else if !errors.Is(e, os.ErrNotExist) {
		return none, errInitialKeyJournal
	}
	if create == nil {
		return none, errInitialKeyJournal
	}
	draft, e := create()
	if e != nil || !lease.Live() || ctx.Err() != nil || draft.Validate(who) != nil {
		return none, errInitialKeyJournal
	}
	payload, e := json.Marshal(draft)
	defer clear(payload)
	if e != nil || durablePrivateCreate(path, payload) != nil {
		return none, errInitialKeyJournal
	}
	return read()
}
