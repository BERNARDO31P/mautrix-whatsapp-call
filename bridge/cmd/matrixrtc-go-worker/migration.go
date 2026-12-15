//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/replay"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
	"go.mau.fi/util/dbutil"
	"golang.org/x/sys/unix"
)

type nativeReadyIdentity struct {
	User   string `json:"user_id"`
	Device string `json:"device_id"`
	Store  struct {
		Device uint64 `json:"device"`
		Inode  uint64 `json:"inode"`
	} `json:"store"`
}

func sameDirectory(a, b string) bool {
	one, e := os.Stat(a)
	if e != nil {
		return false
	}
	two, e := os.Stat(b)
	return e == nil && os.SameFile(one, two)
}

func separatedMigrationRoots(fallback, target string) bool {
	return fallback != target && !within(fallback, target) && !within(target, fallback) &&
		!sameDirectory(fallback, target) && privateDir(fallback, false) == nil && privateDir(target, false) == nil
}

func absentFile(path string) bool {
	_, e := os.Lstat(path)
	return errors.Is(e, os.ErrNotExist)
}

type nativeRecoverySnapshot struct {
	path                 string
	marker               [32]byte
	storeDev, storeIno   uint64
	secretDev, secretIno uint64
	secretSize           int64
	secretChanged        unix.Timespec
}

// snapshotNativeRecovery validates the native readiness marker and crypto
// inode without opening the Rust database or reading the native access
// token. It does not wait for or interfere with the active native worker.
func snapshotNativeRecovery(c config, d deviceConfig, fallback string) (nativeRecoverySnapshot, error) {
	if d.InitialOnly || d.FallbackDevice == "" || d.Device == "" || d.Device == d.FallbackDevice {
		return nativeRecoverySnapshot{}, errConfig
	}
	return observeNativeRecovery(c.StateDir, d.User, d.FallbackDevice, fallback)
}

func observeNativeRecovery(goState, user, nativeDevice, fallback string) (nativeRecoverySnapshot, error) {
	var result nativeRecoverySnapshot
	if user == "" || nativeDevice == "" || !separatedMigrationRoots(fallback, goState) ||
		!absentFile(filepath.Join(goState, "identities")) {
		return result, errConfig
	}
	hash := sha256.Sum256([]byte(user))
	folder := filepath.Join(fallback, "identities", hex.EncodeToString(hash[:]))
	crypto := filepath.Join(folder, "crypto")
	if privateDir(folder, false) != nil || privateDir(crypto, false) != nil {
		return result, errConfig
	}
	if !absentFile(filepath.Join(folder, "recovery-init-pending.json")) {
		return result, errConfig
	}
	raw, e := readPrivateFile(filepath.Join(folder, "matrixrtc-ready-v1"), 16*1024)
	if e != nil {
		return result, errConfig
	}
	defer clear(raw)
	var marker nativeReadyIdentity
	if strictjson.Decode(raw, &marker, true) != nil || marker.User != user || marker.Device != nativeDevice || marker.Store.Inode == 0 {
		return result, errConfig
	}
	var store unix.Stat_t
	if unix.Lstat(filepath.Join(crypto, "matrix-sdk-crypto.sqlite3"), &store) != nil ||
		store.Mode&unix.S_IFMT != unix.S_IFREG || store.Size <= 0 || store.Mode&0077 != 0 ||
		store.Uid != uint32(os.Geteuid()) || store.Dev != marker.Store.Device || store.Ino != marker.Store.Inode {
		return result, errConfig
	}
	path := filepath.Join(folder, "recovery-key.txt")
	var credential unix.Stat_t
	if unix.Lstat(path, &credential) != nil || credential.Mode&unix.S_IFMT != unix.S_IFREG ||
		credential.Mode&0077 != 0 || credential.Uid != uint32(os.Geteuid()) || credential.Size <= 0 || credential.Size > 4096 {
		return result, errConfig
	}
	return nativeRecoverySnapshot{path: path, marker: sha256.Sum256(raw), storeDev: store.Dev, storeIno: store.Ino,
		secretDev: credential.Dev, secretIno: credential.Ino, secretSize: credential.Size, secretChanged: credential.Ctim}, nil
}

func readNativeRecovery(c config, d deviceConfig, fallback string, expected nativeRecoverySnapshot) ([]byte, error) {
	now, e := snapshotNativeRecovery(c, d, fallback)
	if e != nil || now != expected {
		return nil, errConfig
	}
	secret, e := readPrivateFile(now.path, 4096)
	if e != nil {
		return nil, errConfig
	}
	after, e := snapshotNativeRecovery(c, d, fallback)
	if e != nil || after != expected {
		clear(secret)
		return nil, errConfig
	}
	return secret, nil
}

func migrationProfile(c config, login, user string) (deviceConfig, bool) {
	for _, d := range c.Profiles {
		if d.Login == login && d.User == user {
			return d, true
		}
	}
	return deviceConfig{}, false
}

// replayInputs never creates a new directory in place of an explicitly
// shared native ledger. Its exact path must already be mounted privately.
func replayInputs(c config) (string, time.Duration, error) {
	if !c.replayContract() {
		return "", 0, errConfig
	}
	path := c.ReplayDir
	create := path == ""
	if create {
		path = filepath.Join(c.StateDir, "seen-calls")
	}
	if e := privateDir(path, create); e != nil {
		return "", 0, e
	}
	retention := replay.DefaultRetention
	if c.ReplayRetentionDays != 0 {
		retention = time.Duration(c.ReplayRetentionDays) * 24 * time.Hour
	}
	return path, retention, nil
}

func verifySharedNativeReplay(c config, fallback string) error {
	if c.ReplayDir == "" || c.ReplayRetentionDays == 0 || !separatedMigrationRoots(fallback, c.StateDir) {
		return errConfig
	}
	at, _, e := replayInputs(c)
	native := filepath.Join(fallback, "seen-calls")
	if e != nil || privateDir(native, false) != nil || !sameDirectory(at, native) {
		return errConfig
	}
	return nil
}

// On a new installation the replay ledger is part of the private Go
// state. Never accept a clean plan that points at a separate old ledger.
func verifyFreshGoReplay(c config) error {
	if c.ReplayRetentionDays == 0 || c.ReplayDir != filepath.Join(c.StateDir, "seen-calls") ||
		privateDir(c.StateDir, false) != nil {
		return errConfig
	}
	_, _, e := replayInputs(c)
	return e
}

func verifyFreshGoInstall(ctx context.Context, c config, fallback string, retention uint16) error {
	if ctx == nil || ctx.Err() != nil || fallback != "" || retention != c.ReplayRetentionDays ||
		verifyFreshGoReplay(c) != nil || workeripc.CheckWorkerSocketDirectory(c.Socket, c.SocketPolicy) != nil {
		return errConfig
	}
	policy, e := readPolicy(c.ApprovalFile)
	if e != nil || verifyCutoverCoverage(c, policy) != nil {
		return errConfig
	}
	lease, e := openStateLease(c.StateDir)
	if e != nil {
		return e
	}
	defer lease.Close()
	for _, d := range c.Profiles {
		if !d.InitialOnly || d.FallbackDevice != "" {
			return errConfig
		}
		task, cancel := context.WithTimeout(ctx, 20*time.Second)
		e = inspectReplacementProfile(task, c, d, lease)
		cancel()
		if e != nil {
			return e
		}
	}
	if _, e = verifyUnchangedApproval(c, policy); e != nil {
		return e
	}
	return verifyFreshGoReplay(c)
}

func verifyCutoverCoverage(c config, p *installedPolicy) error {
	if !c.EnableCalls || p == nil || len(p.routes)+len(p.ownerRoutes)+len(p.callLinks) == 0 || c.SocketPolicy == nil ||
		c.EnableGroups && len(p.publishers) == 0 {
		return errConfig
	}
	profiles := make(map[[2]string]deviceConfig, len(c.Profiles))
	for _, d := range c.Profiles {
		profiles[[2]string{d.Login, d.User}] = d
	}
	for _, route := range p.routes {
		main := profiles[[2]string{route.Login, route.Ghost}]
		if main.Device == "" {
			return errConfig
		}
	}
	for route := range p.ownerRoutes {
		main := profiles[[2]string{route.Login, route.Ghost}]
		if main.Device == "" {
			return errConfig
		}
	}
	for link := range p.callLinks {
		if profiles[[2]string{link.Login, link.Bot}].Device == "" {
			return errConfig
		}
	}
	for _, p := range p.publishers {
		target := profiles[[2]string{p.Login, p.Ghost}]
		if target.Device == "" || target.Device != p.MatrixDevice {
			return errConfig
		}
	}
	return nil
}

// verifyCutover checks candidate identity and the shared anti-replay barrier
// before a deployment operator considers switching. It does not write the
// connector's routing, stop the fallback, or alter either device account.
func verifyCutover(ctx context.Context, c config, fallback string, nativeRetention uint16) error {
	if ctx == nil || ctx.Err() != nil || nativeRetention == 0 || c.ReplayRetentionDays != nativeRetention ||
		verifySharedNativeReplay(c, fallback) != nil || workeripc.CheckWorkerSocketDirectory(c.Socket, c.SocketPolicy) != nil {
		return errConfig
	}
	policy, e := readPolicy(c.ApprovalFile)
	if e != nil || verifyCutoverCoverage(c, policy) != nil {
		return errConfig
	}
	lease, e := openStateLease(c.StateDir)
	if e != nil {
		return e
	}
	defer lease.Close()
	for _, d := range c.Profiles {
		if d.InitialOnly {
			if verifyNoNativeProfileForInitial(initialProvisionPlan{NativeState: fallback, User: d.User}) != nil {
				return errConfig
			}
		} else {
			if _, e = snapshotNativeRecovery(c, d, fallback); e != nil {
				return e
			}
		}
		task, cancel := context.WithTimeout(ctx, 20*time.Second)
		e = inspectReplacementProfile(task, c, d, lease)
		cancel()
		if e != nil {
			return e
		}
	}
	if _, e = verifyUnchangedApproval(c, policy); e != nil {
		return e
	}
	return verifySharedNativeReplay(c, fallback)
}

func verifyUnchangedApproval(c config, previous *installedPolicy) (*installedPolicy, error) {
	next, e := readPolicy(c.ApprovalFile)
	if e != nil || next == nil || next.revision != previous.revision || !equalPolicy(previous, next) {
		return nil, errConfig
	}
	return next, nil
}

func inspectReplacementProfile(task context.Context, c config, d deviceConfig, lease *stateLease) error {
	dir := deviceDirectory(c.StateDir, d)
	if privateDir(dir, false) != nil || bindDeviceDirectory(dir, d, false) != nil {
		return errConfig
	}
	path, e := secureDBPath(dir, false)
	if e != nil {
		return errConfig
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_query_only=1&_busy_timeout=1000"}
	raw, e := sql.Open("sqlite3", dsn.String())
	if e != nil {
		return errConfig
	}
	defer raw.Close()
	raw.SetMaxOpenConns(1)
	db, e := dbutil.NewWithDB(raw, "sqlite3")
	if e != nil {
		return errConfig
	}
	auth, enroll, release, e := openEnrollmentInputs(c, d, lease, db)
	if e != nil {
		return errConfig
	}
	defer release()
	profile, e := prepared.OpenDeviceProfile(task, auth, enroll)
	if e != nil {
		return e
	}
	defer profile.Close()
	pin := profile.Pin()
	lane, e := auth.OpenDeviceProvisioning(task, pin.User, pin.Device, profile.Live)
	if e != nil {
		return e
	}
	if d.InitialOnly {
		draft, e := initialDraftWithLease(task, c.StateDir, lane.Identity(), lease, nil)
		if e != nil {
			return e
		}
		version, e := initialBackupVersionPin(c.StateDir, d.User)
		if e != nil || checkInitialRecoveryReadback(task, lane, draft) != nil || verifyInitialBackupReadOnly(task, lane, draft, pin, version) != nil {
			return errConfig
		}
		return nil
	}
	_, _, e = migratedBackupBinding(task, dir, lane, pin)
	return e
}
