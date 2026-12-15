//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/util/dbutil"
	"golang.org/x/sys/unix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/id"
)

type provisionBinding struct {
	User, Device, Fallback, AccountID string
	MasterDigest                      [32]byte
	InitialOnly                       bool `json:",omitempty"`
}

func bindingFor(d deviceConfig) provisionBinding {
	return provisionBinding{User: d.User, Device: d.Device, Fallback: d.FallbackDevice, AccountID: d.Account,
		MasterDigest: sha256.Sum256([]byte(d.ApprovedMaster)), InitialOnly: d.InitialOnly}
}

// bindDeviceDirectory reserves identity ownership before creating any SQLite
// account. A replaced pickle/account cannot be accepted under the same path.
func bindDeviceDirectory(dir string, d deviceConfig, create bool) error {
	path := filepath.Join(dir, "identity.json")
	body, e := json.Marshal(bindingFor(d))
	if e != nil {
		return errConfig
	}
	got, e := readPrivateFile(path, 16*1024)
	if e == nil {
		if subtle.ConstantTimeCompare(body, got) != 1 {
			return errConfig
		}
		return nil
	}
	if !create {
		return errConfig
	}
	if _, e = os.Lstat(path); !errors.Is(e, os.ErrNotExist) {
		return errConfig
	}
	// Explicitly never take over an existing database without our binding.
	if _, e = os.Lstat(filepath.Join(dir, "crypto.sqlite")); !errors.Is(e, os.ErrNotExist) {
		return errConfig
	}
	f, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return errConfig
	}
	_, e = f.Write(body)
	if e == nil {
		e = f.Sync()
	}
	if closeErr := f.Close(); e == nil {
		e = closeErr
	}
	if e != nil {
		return errConfig
	}
	dirFD, e := os.Open(dir)
	if e != nil {
		return errConfig
	}
	defer dirFD.Close()
	if dirFD.Sync() != nil {
		return errConfig
	}
	return nil
}

func secureDBPath(dir string, create bool) (string, error) {
	path := filepath.Join(dir, "crypto.sqlite")
	if create {
		f, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil && !errors.Is(e, os.ErrExist) {
			return "", errConfig
		}
		if e == nil && f.Close() != nil {
			return "", errConfig
		}
	}
	fd, e := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if e != nil {
		return "", errConfig
	}
	var st unix.Stat_t
	e = unix.Fstat(fd, &st)
	_ = unix.Close(fd)
	if e != nil || st.Uid != uint32(os.Geteuid()) || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0077 != 0 {
		return "", errConfig
	}
	return path, nil
}

func openEnrollmentInputs(c config, d deviceConfig, lease *stateLease, db *dbutil.Database) (*focus.Authorization, prepared.DedicatedGoEnrollment, func(), error) {
	return openEnrollmentInputsTransport(c, d, lease, db, nil)
}

func openEnrollmentInputsTransport(c config, d deviceConfig, lease *stateLease, db *dbutil.Database, transport http.RoundTripper) (*focus.Authorization, prepared.DedicatedGoEnrollment, func(), error) {
	var none prepared.DedicatedGoEnrollment
	pickle, e := readPrivateFile(d.PickleFile, 256)
	if e != nil {
		return nil, none, nil, e
	}
	pickleKey, e := base64.RawStdEncoding.Strict().DecodeString(strings.TrimSpace(string(pickle)))
	clear(pickle)
	if e != nil || len(pickleKey) < 32 || len(pickleKey) > 64 {
		clear(pickleKey)
		return nil, none, nil, errConfig
	}
	release := func() { clear(pickleKey) }
	token, e := readPrivateFile(d.TokenFile, 32*1024)
	if e != nil {
		release()
		return nil, none, nil, e
	}
	defer clear(token)
	policy, e := focus.NewLocalPolicy(c.ServerName)
	if e != nil {
		release()
		return nil, none, nil, errConfig
	}
	bearer := strings.TrimSpace(string(token))
	var auth *focus.Authorization
	if c.Homeserver == "http://synapse:8008" {
		auth, e = focus.NewComposeAuthorization(bearer, policy, transport)
	} else {
		auth, e = focus.NewAuthorization(c.Homeserver, bearer, policy, transport)
	}
	if e != nil {
		release()
		return nil, none, nil, errConfig
	}
	master, e := base64.RawStdEncoding.Strict().DecodeString(d.ApprovedMaster)
	if e != nil || len(master) != 32 {
		release()
		return nil, none, nil, errConfig
	}
	enroll := prepared.DedicatedGoEnrollment{DB: db, Owner: &sync.Mutex{}, AccountID: d.Account,
		PickleKey: pickleKey, Lease: lease, User: d.User, Device: d.Device, FallbackDevice: d.FallbackDevice, ApprovedMaster: [32]byte(master), InitialOnly: d.InitialOnly}
	return auth, enroll, release, nil
}

func provisionGoDevice(ctx context.Context, c config, login, ghost, recoveryFile, kind string, otks int) error {
	if ctx == nil || ctx.Err() != nil || login == "" || ghost == "" || otks < 1 || otks > 50 {
		return errConfig
	}
	d, ok := migrationProfile(c, login, ghost)
	if !ok {
		return errConfig
	}
	return provisionGoDeviceFrom(ctx, c, d, kind, otks, func() ([]byte, error) { return readPrivateFile(recoveryFile, 4096) })
}

func provisionGoDeviceFrom(ctx context.Context, c config, d deviceConfig, kind string, otks int, input func() ([]byte, error)) error {
	if ctx == nil || ctx.Err() != nil || d.InitialOnly || input == nil || otks < 1 || otks > 50 {
		return errConfig
	}
	var keyType prepared.RecoveryKind
	switch kind {
	case "key":
		keyType = prepared.RecoveryKey
	case "passphrase":
		keyType = prepared.RecoveryPassphrase
	case "existing":
		keyType = prepared.RecoveryExistingCredential
	default:
		return errConfig
	}
	recovery, e := input()
	if e != nil {
		return e
	}
	defer clear(recovery)
	secret := strings.TrimRight(string(recovery), "\r\n")
	if keyType == prepared.RecoveryExistingCredential {
		// The native provisioner applies trim() to its own file.
		secret = strings.TrimSpace(secret)
	}
	if secret == "" {
		return errConfig
	}
	if e = privateDir(c.StateDir, false); e != nil {
		return e
	}
	lock, e := openStateLease(c.StateDir)
	if e != nil {
		return e
	}
	defer lock.Close()
	if e = privateDir(filepath.Join(c.StateDir, "devices"), true); e != nil {
		return e
	}
	dir := deviceDirectory(c.StateDir, d)
	if e = privateDir(dir, true); e != nil {
		return e
	}
	if e = bindDeviceDirectory(dir, d, true); e != nil {
		return e
	}
	dbPath, e := secureDBPath(dir, true)
	if e != nil {
		return e
	}
	dsn := url.URL{Scheme: "file", Path: dbPath, RawQuery: "mode=rw&_busy_timeout=5000&_synchronous=FULL&_foreign_keys=on"}
	raw, e := sql.Open("sqlite3", dsn.String())
	if e != nil {
		return errConfig
	}
	defer raw.Close()
	raw.SetMaxOpenConns(1)
	db, e := dbutil.NewWithDB(raw, "sqlite3")
	if e != nil {
		return e
	}
	auth, cfg, release, e := openEnrollmentInputs(c, d, lock, db)
	if e != nil {
		return e
	}
	defer release()
	task, stop := context.WithTimeout(ctx, 60*time.Second)
	defer stop()
	// Create the dedicated crypto schema only during this explicit path;
	// normal startup never migrates another identity's account.
	store := crypto.NewSQLCryptoStore(db, nil, cfg.AccountID, id.DeviceID(cfg.Device), cfg.PickleKey)
	if e = store.DB.Upgrade(task); e != nil {
		return e
	}
	credential := prepared.RecoveryCredential{Kind: keyType, Secret: secret}
	profile, e := prepared.PrepareDeviceProfile(task, auth, cfg, credential, otks)
	if e != nil {
		return e
	}
	defer profile.Close()
	return storeMigratedBackupBinding(task, dir, profile, auth, credential)
}
