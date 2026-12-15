//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"path/filepath"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/migrationroute"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"golang.org/x/sys/unix"
)

type legacyTrustWitness struct {
	Ghost       string                 `json:"ghost_mxid"`
	OldDevice   string                 `json:"native_device_id"`
	ReadySHA    string                 `json:"native_readiness_sha256"`
	Proof       trust.LegacyStoreProof `json:"proof"`
	Caller      string                 `json:"caller,omitempty"`
	Device      string                 `json:"caller_device,omitempty"`
	OwnerMaster string                 `json:"caller_owner_master,omitempty"`
}

const legacyTrustWitnessName = "native-legacy-trust.json"

// A closed WAL-mode database may have no WAL or SHM files. SQLite normally
// creates them even for a read-only connection, which cannot work on the
// deliberately read-only native mount. Certificate checks still require the
// readiness marker, live path, and unchanged main file. Never ignore a WAL
// that actually exists or appeared during the read.
type legacyTrustSnapshot struct {
	native         nativeRecoverySnapshot
	dormant        bool
	storeChanged   unix.Timespec
	storeLength    int64
	dirChanged     unix.Timespec
	dirDev, dirIno uint64
}

func inspectLegacyTrustSnapshot(goState, nativeState, ghost, oldDevice string) (legacyTrustSnapshot, error) {
	before, err := observeNativeRecovery(goState, ghost, oldDevice, nativeState)
	if err != nil {
		return legacyTrustSnapshot{}, legacyPreparationStopped("native identity files do not match the readiness record")
	}
	dbPath := filepath.Join(filepath.Dir(before.path), "crypto", "matrix-sdk-crypto.sqlite3")
	var meta, dir unix.Stat_t
	if unix.Lstat(dbPath, &meta) != nil || meta.Dev != before.storeDev || meta.Ino != before.storeIno ||
		meta.Mode&unix.S_IFMT != unix.S_IFREG || meta.Mode&0077 != 0 || meta.Uid != uint32(os.Geteuid()) ||
		unix.Lstat(filepath.Dir(dbPath), &dir) != nil || dir.Mode&unix.S_IFMT != unix.S_IFDIR {
		return legacyTrustSnapshot{}, legacyPreparationStopped("native crypto database is not the expected private file")
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		path := dbPath + suffix
		st, e := os.Lstat(path)
		if os.IsNotExist(e) {
			continue
		}
		var info unix.Stat_t
		if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 ||
			unix.Lstat(path, &info) != nil || info.Uid != uint32(os.Geteuid()) {
			return legacyTrustSnapshot{}, legacyPreparationStopped("native crypto transaction files are not private regular files")
		}
	}
	out := legacyTrustSnapshot{native: before}
	if absentFile(dbPath+"-wal") && absentFile(dbPath+"-shm") && absentFile(dbPath+"-journal") {
		out.dormant = true
		out.storeChanged, out.storeLength = meta.Ctim, meta.Size
		out.dirChanged, out.dirDev, out.dirIno = dir.Ctim, dir.Dev, dir.Ino
	}
	return out, nil
}

func openLegacyTrustSnapshot(goState, nativeState, ghost, oldDevice string) (*sql.DB, legacyTrustSnapshot, error) {
	before, e := inspectLegacyTrustSnapshot(goState, nativeState, ghost, oldDevice)
	if e != nil {
		return nil, legacyTrustSnapshot{}, e
	}
	dbPath := filepath.Join(filepath.Dir(before.native.path), "crypto", "matrix-sdk-crypto.sqlite3")
	dsn := url.URL{Scheme: "file", Path: dbPath, RawQuery: "mode=ro&_query_only=1&_busy_timeout=900"}
	if before.dormant {
		dsn.RawQuery += "&immutable=1"
	}
	db, e := sql.Open("sqlite3", dsn.String())
	if e != nil {
		return nil, legacyTrustSnapshot{}, legacyPreparationStopped("native crypto database could not be opened read-only")
	}
	db.SetMaxOpenConns(1)
	return db, before, nil
}
func readScopedLegacyTrust(ctx context.Context, goState, nativeState string, target issueTarget, caller, device string, passphrase []byte) (migrationroute.GhostPin, legacyTrustWitness, error) {
	if ctx == nil || ctx.Err() != nil {
		return migrationroute.GhostPin{}, legacyTrustWitness{}, errConfig
	}
	db, before, err := openLegacyTrustSnapshot(goState, nativeState, target.User, target.FallbackDevice)
	if err != nil {
		return migrationroute.GhostPin{}, legacyTrustWitness{}, errConfig
	}
	defer db.Close()
	pin, proof, err := trust.ReadLegacyPinWithProof(ctx, db, passphrase, target.User, caller, device)
	if err != nil || ctx.Err() != nil {
		return migrationroute.GhostPin{}, legacyTrustWitness{}, errConfig
	}
	after, err := inspectLegacyTrustSnapshot(goState, nativeState, target.User, target.FallbackDevice)
	if err != nil || before != after {
		return migrationroute.GhostPin{}, legacyTrustWitness{}, errConfig
	}
	witness := legacyTrustWitness{Ghost: target.User, OldDevice: target.FallbackDevice, ReadySHA: hex.EncodeToString(before.native.marker[:]), Proof: proof}
	if pin.OwnerCrossSigned && pin.Master != "" {
		witness.Caller, witness.Device, witness.OwnerMaster = pin.User, pin.Device, pin.Master
	}
	return migrationroute.GhostPin{Ghost: target.User, GhostDevice: target.FallbackDevice, Pin: pin}, witness, nil
}

func verifyLegacyTrustWitness(ctx context.Context, goState, nativeState string, witness legacyTrustWitness) error {
	if ctx == nil || ctx.Err() != nil {
		return errConfig
	}
	db, before, e := openLegacyTrustSnapshot(goState, nativeState, witness.Ghost, witness.OldDevice)
	if e != nil {
		return errConfig
	}
	defer db.Close()
	if hex.EncodeToString(before.native.marker[:]) != witness.ReadySHA || trust.RecheckLegacyStoreProof(ctx, db, witness.Proof) != nil {
		return errConfig
	}
	after, e := inspectLegacyTrustSnapshot(goState, nativeState, witness.Ghost, witness.OldDevice)
	if e != nil || before != after || ctx.Err() != nil {
		return errConfig
	}
	return nil
}
