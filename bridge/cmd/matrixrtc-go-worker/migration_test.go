//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/replay"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
	"golang.org/x/sys/unix"
)

type nativeMigrationFixture struct {
	config                                 config
	device                                 deviceConfig
	fallback, marker, credential, database string
	markerBytes                            []byte
}

func migrationFixture(t *testing.T) nativeMigrationFixture {
	t.Helper()
	root := t.TempDir()
	native, goState := filepath.Join(root, "native"), filepath.Join(root, "go")
	d := deviceConfig{Login: "login", User: "@fixture:example.org", Device: "GO", FallbackDevice: "RUST", Account: "approved"}
	sum := sha256.Sum256([]byte(d.User))
	folder := filepath.Join(native, "identities", hex.EncodeToString(sum[:]))
	crypto := filepath.Join(folder, "crypto")
	for _, directory := range []string{crypto, goState, filepath.Join(native, "seen-calls")} {
		if e := os.MkdirAll(directory, 0700); e != nil {
			t.Fatal(e)
		}
	}
	v := nativeMigrationFixture{config: config{StateDir: goState}, device: d, fallback: native,
		marker: filepath.Join(folder, "matrixrtc-ready-v1"), credential: filepath.Join(folder, "recovery-key.txt"),
		database: filepath.Join(crypto, "matrix-sdk-crypto.sqlite3")}
	if e := os.WriteFile(v.database, []byte("Rust crypto fixture; must remain untouched"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(v.credential, []byte("placeholder for synthetic recovery only"), 0600); e != nil {
		t.Fatal(e)
	}
	var st unix.Stat_t
	if e := unix.Lstat(v.database, &st); e != nil {
		t.Fatal(e)
	}
	record := nativeReadyIdentity{User: d.User, Device: d.FallbackDevice}
	record.Store.Device, record.Store.Inode = st.Dev, st.Ino
	buf, e := json.Marshal(record)
	if e != nil {
		t.Fatal(e)
	}
	v.markerBytes = buf
	if e = os.WriteFile(v.marker, buf, 0600); e != nil {
		t.Fatal(e)
	}
	return v
}

func TestMigrationReadsOnlyMatchingNativeRecoveryAndNoNativeToken(t *testing.T) {
	v := migrationFixture(t)
	s, e := snapshotNativeRecovery(v.config, v.device, v.fallback)
	if e != nil || s.path != v.credential {
		t.Fatal("exact native readiness snapshot could not be read:", e)
	}
	recovery, e := readNativeRecovery(v.config, v.device, v.fallback, s)
	if e != nil || string(recovery) != "placeholder for synthetic recovery only" {
		t.Fatal("selected synthetic recovery could not be read:", e)
	}
	if got, e := os.ReadFile(v.database); e != nil || string(got) != "Rust crypto fixture; must remain untouched" {
		t.Fatal("the native account data was changed", e)
	}
	if got, e := os.ReadFile(v.marker); e != nil || string(got) != string(v.markerBytes) {
		t.Fatal("the native readiness marker was changed", e)
	}
	if e := os.WriteFile(v.credential, []byte("a simultaneously changed recovery credential"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e := readNativeRecovery(v.config, v.device, v.fallback, s); e == nil {
		t.Fatal("changed secret was accepted under the old checked state")
	}
}

func TestMigrationRefusesNativeAliasUnsafeOrIncompleteEvidence(t *testing.T) {
	v := migrationFixture(t)
	bad := v.device
	bad.FallbackDevice = "OTHER"
	if _, e := snapshotNativeRecovery(v.config, bad, v.fallback); e == nil {
		t.Fatal("different fallback device was accepted")
	}
	other := v.config
	other.StateDir = v.fallback
	if _, e := snapshotNativeRecovery(other, v.device, v.fallback); e == nil {
		t.Fatal("migration allowed provisioning in the original native store")
	}
	path := filepath.Join(filepath.Dir(v.marker), "recovery-init-pending.json")
	if e := os.WriteFile(path, []byte("{}"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e := snapshotNativeRecovery(v.config, v.device, v.fallback); e == nil {
		t.Fatal("unfinished fallback recovery was accepted")
	}
	if e := os.Remove(path); e != nil {
		t.Fatal(e)
	}
	if e := os.Rename(v.database, v.database+".retained"); e != nil {
		t.Fatal(e)
	}
	if e := os.Symlink(v.database+".retained", v.database); e != nil {
		t.Fatal(e)
	}
	if _, e := snapshotNativeRecovery(v.config, v.device, v.fallback); e == nil {
		t.Fatal("symlinked fallback crypto store was accepted")
	}
}

func TestCutoverRequiresExactSharedReplayDirectoryAndRetainsOldCallBarriers(t *testing.T) {
	v := migrationFixture(t)
	v.config.Socket = filepath.Join(v.config.StateDir, "worker.sock")
	v.config.ReplayDir = filepath.Join(v.fallback, "seen-calls")
	v.config.ReplayRetentionDays = 120
	if e := verifySharedNativeReplay(v.config, v.fallback); e != nil {
		t.Fatal("valid shared replay directory was refused:", e)
	}
	r, e := replay.OpenExisting(v.config.ReplayDir, 120*24*time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	if ok, e := r.Register(ctx, "approved-login", "native-call"); e != nil || !ok {
		t.Fatal("native-format replay entry not written:", e)
	}
	if e = r.Close(); e != nil {
		t.Fatal(e)
	}
	at, keep, e := replayInputs(v.config)
	if e != nil {
		t.Fatal(e)
	}
	r, e = replay.OpenExisting(at, keep)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if ok, e := r.Register(ctx, "approved-login", "native-call"); e != nil || ok {
		t.Fatal("candidate reused an existing native call ID")
	}
	copy := v.config
	copy.ReplayDir = filepath.Join(copy.StateDir, "seen-calls")
	if e := os.Mkdir(copy.ReplayDir, 0700); e != nil {
		t.Fatal(e)
	}
	if e := verifySharedNativeReplay(copy, v.fallback); e == nil {
		t.Fatal("independent ledger mistaken for the exact same physical barrier")
	}
}

func TestCutoverCannotDropUnpreparedRoutesOrChangePreparedGhostDevice(t *testing.T) {
	v := migrationFixture(t)
	c := v.config
	c.EnableCalls = true
	c.SocketPolicy = &workeripc.LocalWorkerSocketPolicy{GroupID: 29319, BridgeUID: 1001}
	c.Profiles = []deviceConfig{v.device}
	route := workeripc.BridgeRoomRoute{Login: v.device.Login, Ghost: v.device.User}
	p := &installedPolicy{routes: map[workeripc.BridgeRoomRoute]workeripc.BridgeRoomRoute{route: route}}
	if e := verifyCutoverCoverage(c, p); e != nil {
		t.Fatal(e)
	}
	foreign := route
	foreign.Login = "another-login"
	p.routes[foreign] = foreign
	if e := verifyCutoverCoverage(c, p); e == nil {
		t.Fatal("cutover appeared ready despite an unprepared caller route")
	}
	delete(p.routes, foreign)
	publisher := workeripc.GroupPublisherPrincipal{Login: v.device.Login, Ghost: v.device.User, MatrixDevice: "NOT-ENROLLED"}
	p.publishers = map[workeripc.GroupPublisherPrincipal]workeripc.GroupPublisherPrincipal{publisher: publisher}
	if e := verifyCutoverCoverage(c, p); e == nil {
		t.Fatal("cutover accepted a wrong independent publisher device")
	}
}

func TestWorkerRejectsAccidentalUseOfNativeStateWithoutCreatingLock(t *testing.T) {
	v := migrationFixture(t)
	if lock, e := openStateLease(v.fallback); lock != nil || e == nil {
		t.Fatal("candidate attempted to take ownership of native state")
	}
	if _, e := os.Lstat(filepath.Join(v.fallback, "go-worker.lock")); !os.IsNotExist(e) {
		t.Fatal("candidate wrote to the native state")
	}
}
