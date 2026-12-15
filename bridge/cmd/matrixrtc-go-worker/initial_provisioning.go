//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// provisionInitialProfile saves a private profile descriptor. It never
// changes service configuration, approves human routes, enables calls, or
// writes to native state. It is idempotent only for the original exact plan.
func provisionInitialProfile(ctx context.Context, p initialProvisionPlan, otks int, transport http.RoundTripper) (string, error) {
	if ctx == nil || ctx.Err() != nil || !p.valid() || otks < 1 || otks > 50 {
		return "", errConfig
	}
	lease, e := openStateLease(p.GoState)
	if e != nil {
		return "", e
	}
	defer lease.Close()
	target, e := issueInitialGoLogin(ctx, p, lease, transport)
	if e != nil {
		return "", e
	}
	tokenFile, pickleFile := p.credentials()
	token, e := readPrivateFile(tokenFile, 32<<10)
	if e != nil {
		return "", e
	}
	defer clear(token)
	auth, e := p.auth(strings.TrimSpace(string(token)), transport)
	if e != nil {
		return "", e
	}
	live := func() bool { return ctx.Err() == nil && lease.Live() }
	lane, e := auth.OpenDeviceProvisioning(ctx, p.User, target.Device, live)
	if e != nil {
		return "", e
	}
	output := filepath.Join(initialIssueFolder(p), "ready-profile.json")
	already := !absentFile(output)
	var createDraft func() (prepared.InitialKeyDraft, error)
	if !already {
		createDraft = func() (prepared.InitialKeyDraft, error) { return prepared.PrepareInitialKeyDraft(ctx, lane) }
	}
	key, e := initialDraftWithLease(ctx, p.GoState, lane.Identity(), lease, createDraft)
	if e != nil {
		return "", e
	}
	tag := sha256.Sum256([]byte(p.Login + "\x00" + p.User))
	d := deviceConfig{Login: p.Login, User: p.User, Device: target.Device, Account: hex.EncodeToString(tag[:]),
		InitialOnly: true, ApprovedMaster: key.Public[event.AccountDataCrossSigningMaster.Type], TokenFile: tokenFile, PickleFile: pickleFile}
	c := config{StateDir: p.GoState, Homeserver: p.Homeserver, ServerName: p.FocusServer}
	if privateDir(filepath.Join(c.StateDir, "devices"), !already) != nil {
		return "", errConfig
	}
	folder := deviceDirectory(c.StateDir, d)
	if privateDir(folder, !already) != nil || bindDeviceDirectory(folder, d, !already) != nil {
		return "", errConfig
	}
	path, e := secureDBPath(folder, !already)
	if e != nil {
		return "", e
	}
	opts := "mode=rw&_busy_timeout=5000&_synchronous=FULL&_foreign_keys=on"
	if already {
		opts = "mode=ro&_query_only=1&_busy_timeout=1000"
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: opts}
	raw, e := sql.Open("sqlite3", dsn.String())
	if e != nil {
		return "", e
	}
	defer raw.Close()
	raw.SetMaxOpenConns(1)
	db, e := dbutil.NewWithDB(raw, "sqlite3")
	if e != nil {
		return "", e
	}
	auth, profileCfg, release, e := openEnrollmentInputsTransport(c, d, lease, db, transport)
	if e != nil {
		return "", e
	}
	defer release()

	descriptor, e := json.Marshal(d)
	if e != nil {
		return "", e
	}
	if already {
		saved, e := readPrivateFile(output, 16<<10)
		defer clear(saved)
		if e != nil || !bytes.Equal(saved, descriptor) {
			return "", errConfig
		}
		profile, e := prepared.OpenDeviceProfile(ctx, auth, profileCfg)
		if e != nil {
			return "", e
		}
		pin := profile.Pin()
		profile.Close()
		wantVersion, e := initialBackupVersionPin(p.GoState, p.User)
		if e != nil || checkInitialRecoveryReadback(ctx, lane, key) != nil || verifyInitialBackupReadOnly(ctx, lane, key, pin, wantVersion) != nil {
			return "", errInitialKeyWrite
		}
		return output, nil
	}
	// The normal worker will never migrate this database; schema setup
	// happens only under explicit onboarding and the exclusive state lock.
	store := crypto.NewSQLCryptoStore(db, nil, profileCfg.AccountID, id.DeviceID(profileCfg.Device), profileCfg.PickleKey)
	if e = store.DB.Upgrade(ctx); e != nil {
		return "", e
	}
	preparedProfile, e := prepareInitialGoEnrollment(ctx, p.GoState, auth, lease, profileCfg, otks)
	if e != nil {
		return "", e
	}
	preparedProfile.Close()
	if !live() || verifyNoNativeProfileForInitial(p) != nil || durablePrivateCreate(output, descriptor) != nil {
		return "", errConfig
	}
	return output, nil
}

// readPreparedInitialProfile imports an explicit previously prepared profile
// without copying secrets or interpreting approval. Cutover and normal
// runtime still verify account and device proofs independently.
func readPreparedInitialProfile(p initialProvisionPlan) (deviceConfig, error) {
	var none deviceConfig
	if !p.valid() || verifyNoNativeProfileForInitial(p) != nil {
		return none, errConfig
	}
	folder := initialIssueFolder(p)
	if privateDir(folder, false) != nil {
		return none, errConfig
	}
	body, e := readPrivateFile(filepath.Join(folder, "issued.json"), 16<<10)
	if e != nil {
		return none, e
	}
	defer clear(body)
	var issued initialIssuedProfile
	if strictjson.Decode(body, &issued, true) != nil || issued.Plan != p || issued.Device == "" {
		return none, errConfig
	}
	record, e := readPrivateFile(filepath.Join(folder, "ready-profile.json"), 16<<10)
	if e != nil {
		return none, e
	}
	defer clear(record)
	var got deviceConfig
	if strictjson.Decode(record, &got, true) != nil {
		return none, errConfig
	}
	root := sha256.Sum256([]byte(p.User))
	draftPath := filepath.Join(p.GoState, "initial-ghost-keys", hex.EncodeToString(root[:])+".json")
	if privateDir(filepath.Dir(draftPath), false) != nil {
		return none, errConfig
	}
	raw, e := readPrivateFile(draftPath, 16<<10)
	if e != nil {
		return none, e
	}
	defer clear(raw)
	var draft prepared.InitialKeyDraft
	who := focus.DeviceInboxIdentity{Homeserver: strings.TrimRight(p.Homeserver, "/"), User: p.User, Device: issued.Device}
	if strictjson.Decode(raw, &draft, true) != nil || draft.Validate(who) != nil {
		return none, errConfig
	}
	token, pickle := p.credentials()
	account := sha256.Sum256([]byte(p.Login + "\x00" + p.User))
	want := deviceConfig{Login: p.Login, User: p.User, Device: issued.Device, InitialOnly: true, Account: hex.EncodeToString(account[:]),
		ApprovedMaster: draft.Public[event.AccountDataCrossSigningMaster.Type], TokenFile: token, PickleFile: pickle}
	if got != want {
		return none, errConfig
	}
	return got, nil
}
