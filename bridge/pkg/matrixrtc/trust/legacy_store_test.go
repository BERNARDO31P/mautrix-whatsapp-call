package trust

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/vmihailenco/msgpack/v5"
)

// Only synthetic public trust rows, not an entire crypto store. Generated
// with Matrix SDK Crypto/Sqlite 0.20.0 and the non-secret fixture passphrase.
type legacyStoreFixture struct {
	Cipher           []byte `json:"cipher"`
	DeviceRow        []byte `json:"device_row"`
	IdentityRow      []byte `json:"identity_row"`
	DeviceUserKey    []byte `json:"device_user_hash"`
	DeviceIDKey      []byte `json:"device_id_hash"`
	IdentityKey      []byte `json:"identity_user_hash"`
	User             string `json:"user"`
	Device           string `json:"id"`
	Master           string `json:"master"`
	Signing          string `json:"signing"`
	Identity         string `json:"identity"`
	Ghost            string `json:"ghost"`
	OwnMaster        string `json:"own_master"`
	OwnDeviceRow     []byte `json:"own_device_row"`
	OwnIdentityRow   []byte `json:"own_identity_row"`
	OwnDeviceUserKey []byte `json:"own_device_user_hash"`
	OwnDeviceIDKey   []byte `json:"own_device_id_hash"`
	OwnIdentityKey   []byte `json:"own_identity_user_hash"`
}

func TestReadLegacyTrustMatchesNativeSDKPublicVector(t *testing.T) {
	body, e := os.ReadFile("testdata/legacy-sdk-0.20.0-public-vector.json")
	var v legacyStoreFixture
	if e != nil || json.Unmarshal(body, &v) != nil {
		t.Fatal("synthetic Matrix SDK fixture unavailable", e)
	}
	path := filepath.Join(t.TempDir(), "native.db")
	write, e := sql.Open("sqlite3", path)
	if e != nil {
		t.Fatal(e)
	}
	defer write.Close()
	if _, e = write.Exec(`CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL);
		CREATE TABLE device(user_id BLOB,device_id BLOB,data BLOB NOT NULL,PRIMARY KEY(user_id,device_id));
		CREATE TABLE identity(user_id BLOB PRIMARY KEY,data BLOB NOT NULL);`); e != nil {
		t.Fatal(e)
	}
	for _, q := range []struct {
		statement string
		args      []any
	}{
		{"INSERT INTO kv VALUES ('version',?1),('cipher',?2)", []any{[]byte{19}, v.Cipher}},
		{"INSERT INTO device VALUES (?1,?2,?3)", []any{v.DeviceUserKey, v.DeviceIDKey, v.DeviceRow}},
		{"INSERT INTO identity VALUES (?1,?2)", []any{v.IdentityKey, v.IdentityRow}},
		{"INSERT INTO device VALUES (?1,?2,?3)", []any{v.OwnDeviceUserKey, v.OwnDeviceIDKey, v.OwnDeviceRow}},
		{"INSERT INTO identity VALUES (?1,?2)", []any{v.OwnIdentityKey, v.OwnIdentityRow}},
	} {
		if _, e = write.Exec(q.statement, q.args...); e != nil {
			t.Fatal(e)
		}
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_query_only=1"}
	read, e := sql.Open("sqlite3", u.String())
	if e != nil {
		t.Fatal(e)
	}
	defer read.Close()
	ctx := context.Background()
	pass := []byte("test-vector-no-real-data")
	if own, e := LegacyOwnProfileMaster(ctx, read, pass, v.Ghost, "GHOST"); e != nil || own != v.OwnMaster {
		t.Fatal("old SDK's verified ghost master was not recovered", e)
	}
	if _, e := LegacyOwnProfileMaster(ctx, read, pass, v.Ghost, v.Device); !errors.Is(e, ErrUntrusted) {
		t.Fatal("peer device was accepted as the original local ghost", e)
	}
	if got, e := LegacyPublicDeviceIDs(ctx, read, pass, v.User); e != nil || len(got) != 1 || got[0] != v.Device {
		t.Fatal("native public device enumeration escaped its caller scope", e)
	}
	before, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	got, proof, e := ReadLegacyPinWithProof(ctx, read, pass, "@ghost:example.invalid", v.User, v.Device)
	if e != nil || got != (LegacyPin{User: v.User, Device: v.Device, Master: v.Master, Signing: v.Signing, Identity: v.Identity, OwnerCrossSigned: true}) {
		t.Fatal("Go did not reproduce the exact native SDK proof", e)
	}
	after, e := os.ReadFile(path)
	if e != nil || string(after) != string(before) {
		t.Fatal("native snapshot was changed by reader")
	}
	for _, q := range []struct {
		pass         []byte
		user, device string
	}{
		{[]byte("wrong"), v.User, v.Device},
		{pass, "@other:example.invalid", v.Device},
		{pass, v.User, "WRONG"},
	} {
		got, e = ReadLegacyPublicPin(ctx, read, q.pass, "@ghost:example.invalid", q.user, q.device)
		if !errors.Is(e, ErrUntrusted) || got != (LegacyPin{}) {
			t.Fatal("reader admitted an unbound passphrase or selector", e)
		}
	}
	if e = RecheckLegacyStoreProof(ctx, read, proof); e != nil {
		t.Fatal("original exact evidence was rejected", e)
	}
	if _, e = write.Exec("UPDATE identity SET data=?", []byte("corrupt")); e != nil {
		t.Fatal(e)
	}
	if _, e = ReadLegacyPublicPin(ctx, read, pass, "@ghost:example.invalid", v.User, v.Device); !errors.Is(e, ErrUntrusted) {
		t.Fatal("corrupt identity was treated as absent", e)
	}
	if e = RecheckLegacyStoreProof(ctx, read, proof); !errors.Is(e, ErrUntrusted) {
		t.Fatal("changed trust passed the late recheck", e)
	}
	if _, e = write.Exec("UPDATE identity SET data=?", v.IdentityRow); e != nil {
		t.Fatal(e)
	}
	if _, e = write.Exec("UPDATE device SET data=?", []byte("corrupt")); e != nil {
		t.Fatal(e)
	}
	if e = RecheckLegacyStoreProof(ctx, read, proof); !errors.Is(e, ErrUntrusted) {
		t.Fatal("changed device passed the late recheck", e)
	}

	if _, e = write.Exec("UPDATE kv SET value=? WHERE key='version'", []byte{20}); e != nil {
		t.Fatal(e)
	}
	if _, e = ReadLegacyPublicPin(ctx, read, pass, "@ghost:example.invalid", v.User, v.Device); !errors.Is(e, ErrUntrusted) {
		t.Fatal("unknown legacy schema was accepted", e)
	}
}

func TestLegacyVerificationLatchRequiresOriginalGhostUserSignature(t *testing.T) {
	f := testFixture(t)
	// All keys in this fixture are synthetic. Public object shapes match
	// the current pinned Rust SDK's already-latched identity records.
	ghostMaster := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
	ghostUserSigner := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{8}, ed25519.SeedSize))
	// Use the Matrix signing helper's fixture user as ghost, and make a
	// separately named peer's master to test verification by that ghost.
	ghost := user
	peer := "@peer:example.invalid"
	peerMaster := pub(ed25519.NewKeyFromSeed(bytes.Repeat([]byte{9}, ed25519.SeedSize)))
	ghostRoot := pub(ghostMaster)
	gs := pub(ghostUserSigner)
	master := func(u, key string) map[string]any {
		return map[string]any{"user_id": u, "usage": []string{"master"}, "keys": map[string]any{"ed25519:" + key: key}}
	}
	userSigning := map[string]any{"user_id": ghost, "usage": []string{"user_signing"}, "keys": map[string]any{"ed25519:" + gs: gs}}
	signWith(t, userSigning, ghostRoot, ghostMaster)
	peerRoot := master(peer, peerMaster)
	wrap := func(state string) []byte {
		data, e := msgpack.Marshal(map[string]any{"Own": map[string]any{"user_id": ghost, "verified": state,
			"master_key": master(ghost, ghostRoot), "user_signing_key": userSigning}})
		if e != nil {
			t.Fatal(e)
		}
		return data
	}
	if legacyGhostSignedMaster(wrap("Verified"), ghost, enc(t, peerRoot)) {
		t.Fatal("unsigned remote master had its verification latch cleared")
	}
	signWith(t, peerRoot, gs, ghostUserSigner)
	if !legacyGhostSignedMaster(wrap("Verified"), ghost, enc(t, peerRoot)) {
		t.Fatal("the original verified ghost's authentic signature was rejected")
	}
	if legacyGhostSignedMaster(wrap("VerificationViolation"), ghost, enc(t, peerRoot)) ||
		legacyGhostSignedMaster(wrap("NeverVerified"), ghost, enc(t, peerRoot)) ||
		legacyGhostSignedMaster(wrap("Verified"), "@different:example.invalid", enc(t, peerRoot)) {
		t.Fatal("revoked or different ghost established old trust")
	}
	gotBody := f.keys
	deviceBody := enc(t, gotBody)
	self := f.response["self_signing_keys"].(map[string]any)[user]
	userRoot := f.response["master_keys"].(map[string]any)[user]
	row, e := msgpack.Marshal(map[string]any{"Other": map[string]any{"version": "2", "user_id": user,
		"master_key": userRoot, "pinned_master_key": master(user, peerMaster), "self_signing_key": self, "previously_verified": false}})
	if e != nil {
		t.Fatal(e)
	}
	decision, e := legacyPublicIdentity(row, deviceBody, user)
	if e != nil || !decision.needsGhostSignature || !decision.ownerSigned {
		t.Fatal("changed master did not require re-verification even though device is owner-cross-signed", e)
	}
}
