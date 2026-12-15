//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

type initialKeyObservation uint8

const (
	initialKeyUncertain initialKeyObservation = iota
	initialKeyMissing
	initialKeyExact
)

var errInitialKeyWrite = errors.New("new ghost key write is uncertain or would change existing keys; no repeat write was sent")

type initialKeyIntent struct {
	Version int    `json:"version"`
	Home    string `json:"homeserver"`
	User    string `json:"user_id"`
	Device  string `json:"device_id"`
	Step    string `json:"step"`
	Digest  string `json:"request_sha256"`
}

// guardedInitialKeyWrite is an offline-testable transaction boundary for a
// single scoped bootstrap operation. It neither chooses the route nor grants
// permission to write. Only operators with exclusive control of the ghost
// may use it: Matrix account_data APIs do not offer compare-and-set. Its
// observer must perform an authenticated read of both the precise artifact
// and its binding; unrecognized or partial results are not 'missing'.
// A durable intent is written before the first mutation, and no absent,
// unknown or changed response permits a resend of an in-flight write.
func guardedInitialKeyWrite(ctx context.Context, privateFolder string, who focus.DeviceInboxIdentity,
	step string, payload []byte, observe func(context.Context) (initialKeyObservation, error),
	send func(context.Context, []byte) error, live func() bool) error {
	switch step {
	case "device-keys", "storage-metadata", "master-secret", "self-signing-secret", "user-signing-secret",
		"storage-selector", "cross-signing-public-keys", "device-signature",
		"backup-version", "backup-secret", "backup-enabled", "backup-compatibility":
	default:
		return errInitialKeyWrite
	}
	if ctx == nil || ctx.Err() != nil || privateDir(privateFolder, false) != nil || who.Homeserver == "" ||
		who.User == "" || who.Device == "" || len(payload) == 0 || len(payload) > 32<<10 ||
		observe == nil || send == nil || live == nil || !live() {
		return errInitialKeyWrite
	}
	current := func() bool { return ctx.Err() == nil && live() }
	observeNow := func() initialKeyObservation {
		if !current() {
			return initialKeyUncertain
		}
		status, err := observe(ctx)
		if err != nil || !current() {
			return initialKeyUncertain
		}
		return status
	}
	h := sha256.Sum256(payload)
	want := initialKeyIntent{1, who.Homeserver, who.User, who.Device, step, hex.EncodeToString(h[:])}
	intent := filepath.Join(privateFolder, step+".intent")
	if _, err := os.Lstat(intent); err == nil {
		body, e := readPrivateFile(intent, 2048)
		defer clear(body)
		var existing initialKeyIntent
		if e == nil && strictjson.Decode(body, &existing, true) == nil && existing == want &&
			observeNow() == initialKeyExact {
			return nil
		}
		return errInitialKeyWrite
	} else if !errors.Is(err, os.ErrNotExist) {
		return errInitialKeyWrite
	}
	if observeNow() != initialKeyMissing || !current() {
		return errInitialKeyWrite
	}
	body, err := json.Marshal(want)
	if err != nil || durablePrivateCreate(intent, body) != nil {
		return errInitialKeyWrite
	}
	// If the state changed while the intent was being saved, refuse the
	// mutation. It remains reserved rather than inviting a blind retry.
	if observeNow() != initialKeyMissing || !current() {
		return errInitialKeyWrite
	}
	data := append([]byte(nil), payload...)
	if currentHash := sha256.Sum256(data); subtle.ConstantTimeCompare(h[:], currentHash[:]) != 1 || !current() {
		clear(data)
		return errInitialKeyWrite
	}
	defer clear(data)
	// The reply cannot prove success or grant another attempt. Inspect
	// authoritative visible state even if the request timed out.
	_ = send(ctx, data)
	if observeNow() != initialKeyExact {
		return errInitialKeyWrite
	}
	return nil
}
