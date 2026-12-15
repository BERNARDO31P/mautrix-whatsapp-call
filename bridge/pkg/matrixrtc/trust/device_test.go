package trust

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"maunium.net/go/mautrix/crypto/canonicaljson"
)

const user = "@alice:example.invalid"
const device = "DEVICE"

type fixture struct {
	validated ValidatedDevice
	response  map[string]any
	keys      map[string]any
	cross     map[string]any
	sign      ed25519.PrivateKey
	self      ed25519.PrivateKey
}

func pub(key ed25519.PrivateKey) string {
	return base64.RawStdEncoding.EncodeToString(key.Public().(ed25519.PublicKey))
}

func signWith(t *testing.T, obj map[string]any, id string, key ed25519.PrivateKey) {
	t.Helper()
	f := map[string]any{}
	for k, v := range obj {
		if k != "signatures" && k != "unsigned" {
			f[k] = v
		}
	}
	body, err := canonicaljson.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	all, _ := obj["signatures"].(map[string]any)
	if all == nil {
		all = map[string]any{}
	}
	bucket, _ := all[user].(map[string]any)
	if bucket == nil {
		bucket = map[string]any{}
	}
	bucket["ed25519:"+id] = base64.RawStdEncoding.EncodeToString(ed25519.Sign(key, body))
	all[user] = bucket
	obj["signatures"] = all
}

func enc(t *testing.T, obj any) []byte {
	t.Helper()
	data, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func testFixture(t *testing.T) fixture {
	t.Helper()
	dev := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	master := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{2}, ed25519.SeedSize))
	self := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{3}, ed25519.SeedSize))
	own := map[string]any{
		"user_id": user, "device_id": device,
		"keys":       map[string]any{"ed25519:" + device: pub(dev), "curve25519:" + device: base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{4}, 32))},
		"algorithms": []string{"m.olm.v1.curve25519-aes-sha2", "m.megolm.v1.aes-sha2"},
		"unsigned":   map[string]any{"device_display_name": "old"},
	}
	signWith(t, own, device, dev)
	signWith(t, own, pub(self), self)
	selfKey := map[string]any{"user_id": user, "usage": []string{"self_signing"}, "keys": map[string]any{"ed25519:" + pub(self): pub(self)}}
	signWith(t, selfKey, pub(master), master)
	masterKey := map[string]any{"user_id": user, "usage": []string{"master"}, "keys": map[string]any{"ed25519:" + pub(master): pub(master)}}
	stored := ValidatedDevice{User: user, Device: device, SignedDevice: enc(t, own), MasterKey: pub(master), OwnerCrossSigned: true}
	return fixture{stored, map[string]any{"device_keys": map[string]any{user: map[string]any{device: own}},
		"master_keys": map[string]any{user: masterKey}, "self_signing_keys": map[string]any{user: selfKey}}, own, selfKey, dev, self}
}

func TestFreshCrossSigningChainAndUnsignedDisplayName(t *testing.T) {
	s := testFixture(t)
	s.keys["unsigned"] = map[string]any{"device_display_name": "new"}
	got, err := Check(s.validated, enc(t, s.response))
	if err != nil || !got.Proof.Confirmed || got.Proof.User != user || got.Proof.Device != device || got.MasterKey != s.validated.MasterKey {
		t.Fatalf("fresh pinned cross-signed identity did not validate: %v", err)
	}
	if got.Proof.SigningKey == ([32]byte{}) || got.Proof.IdentityKey != ([32]byte{4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4}) {
		t.Fatal("unexpected keys")
	}
}

func TestFreshQueryNeverApprovesAnUnconfirmedChangedOrIncompleteIdentity(t *testing.T) {
	for name, apply := range map[string]func(*fixture){
		"federation_failure": func(s *fixture) {
			s.response["failures"] = map[string]any{"example.invalid": map[string]any{"status": 503}}
		},
		"unknown_peer":                       func(s *fixture) { delete(s.response, "device_keys") },
		"master_lost":                        func(s *fixture) { delete(s.response, "master_keys") },
		"unapproved_change":                  func(s *fixture) { s.validated.NeedsApproval = true },
		"verification_lost":                  func(s *fixture) { s.validated.VerificationLost = true },
		"blocked_device":                     func(s *fixture) { s.validated.Blocked = true },
		"device_unsigned_alone_is_not_trust": func(s *fixture) { s.validated.OwnerCrossSigned = false },
		"master_mismatch":                    func(s *fixture) { s.validated.MasterKey = "old-master" },
		"new_device_public_keys_not_pinned": func(s *fixture) {
			s.keys["keys"].(map[string]any)["curve25519:"+device] = base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32))
		},
		"removed_present_cross_signing_key": func(s *fixture) { delete(s.response, "self_signing_keys"); s.validated.DirectlyVerified = true },
		"bad_fresh_master_signature":        func(s *fixture) { s.cross["signatures"] = map[string]any{} },
		"wrong_device_owner_signature": func(s *fixture) {
			signs := s.keys["signatures"].(map[string]any)[user].(map[string]any)
			delete(signs, "ed25519:"+pub(s.self))
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := testFixture(t)
			apply(&s)
			if _, err := Check(s.validated, enc(t, s.response)); !errors.Is(err, ErrUntrusted) {
				t.Fatalf("accepted unsafe device state: %v", err)
			}
		})
	}
}

func TestLocalVerificationStillNeedsTheFreshDeviceSelfSignature(t *testing.T) {
	s := testFixture(t)
	s.validated.OwnerCrossSigned = false
	s.validated.DirectlyVerified = true
	s.validated.MasterKey = ""
	delete(s.response, "master_keys")
	delete(s.response, "self_signing_keys")
	if _, err := Check(s.validated, enc(t, s.response)); err != nil {
		t.Fatalf("local pin plus valid fresh device declined: %v", err)
	}
	s.keys["signatures"] = map[string]any{}
	s.validated.SignedDevice = enc(t, s.keys)
	if _, err := Check(s.validated, enc(t, s.response)); !errors.Is(err, ErrUntrusted) {
		t.Fatal("matching unverified stored bytes were trusted")
	}
}

type queryFn func(context.Context, string) ([]byte, error)

func (f queryFn) QueryDeviceKeys(c context.Context, u string) ([]byte, error) { return f(c, u) }

type storeFn func(context.Context, string, string) (ValidatedDevice, error)

func (f storeFn) ReadValidatedDevice(c context.Context, u, d string) (ValidatedDevice, error) {
	return f(c, u, d)
}

func TestRefreshDoesNotFallBackToValidatedCacheWhenQueryFails(t *testing.T) {
	s := testFixture(t)
	localReads := 0
	store := storeFn(func(_ context.Context, u, d string) (ValidatedDevice, error) { localReads++; return s.validated, nil })
	failed := queryFn(func(context.Context, string) ([]byte, error) { return nil, errors.New("fresh query unavailable") })
	if _, err := Refresh(context.Background(), failed, store, user, device); err == nil || localReads != 0 {
		t.Fatal("cached device authorized after a failed fresh query")
	}
	fresh := queryFn(func(context.Context, string) ([]byte, error) { return enc(t, s.response), nil })
	if _, err := Refresh(context.Background(), fresh, store, user, device); err != nil || localReads != 1 {
		t.Fatalf("fresh device refresh failed: %v", err)
	}
}

func TestExactBatchTrustReturnsNoPartialApprovalWithUnknownOrRevokedMember(t *testing.T) {
	s := testFixture(t)
	raw := enc(t, s.response)
	ok, e := CheckBatch([]ValidatedDevice{s.validated}, raw)
	if e != nil || !ok[user].Proof.Confirmed {
		t.Fatal("valid signed record in batch rejected:", e)
	}
	missing := s.validated
	missing.User = "@unknown:example.invalid"
	bad := s.validated
	bad.VerificationLost = true
	for _, approved := range [][]ValidatedDevice{{s.validated, missing}, {s.validated, s.validated}, {bad}} {
		if partial, e := CheckBatch(approved, raw); e == nil || partial != nil {
			t.Fatal("batch permitted duplicate, stale, unknown or partial approval")
		}
	}
}

// A Rust worker can have directly verified a device without an owner
// signature. The same /keys/query response is visible to workers that
// have never verified it. An upgrade must not create trust from that
// response, even when the account master in the response is correct.
func TestLegacyDirectTrustCannotBeRecoveredFromCurrentKeys(t *testing.T) {
	s := testFixture(t)
	delete(s.keys["signatures"].(map[string]any)[user].(map[string]any), "ed25519:"+pub(s.self))
	raw := enc(t, s.response)
	local := s.validated
	local.OwnerCrossSigned = false
	local.DirectlyVerified = true
	local.SignedDevice = enc(t, s.keys)
	if _, err := Check(local, raw); err != nil {
		t.Fatalf("exact independently verified legacy device rejected: %v", err)
	}
	unknown := local
	unknown.DirectlyVerified = false
	if _, err := Check(unknown, raw); !errors.Is(err, ErrUntrusted) {
		t.Fatalf("identical keys without legacy trust were accepted: %v", err)
	}
	if _, _, err := RecordOwnerSignedWithPinnedMaster(raw, user, device, local.MasterKey); !errors.Is(err, ErrUntrusted) {
		t.Fatalf("upgrade inferred local trust from a peer's current public keys: %v", err)
	}
}

func TestVerifyLegacyPinNeedsBothExactKeysAndUnchangedMaster(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*fixture, *LegacyPin)
		ok     bool
	}{
		{"owner cross-signed", func(*fixture, *LegacyPin) {}, true},
		{"directly verified with master", func(s *fixture, p *LegacyPin) {
			p.DirectlyVerified = true
			p.OwnerCrossSigned = false
			delete(s.keys["signatures"].(map[string]any)[user].(map[string]any), "ed25519:"+pub(s.self))
		}, true},
		{"direct-only, originally no master", func(s *fixture, p *LegacyPin) {
			p.DirectlyVerified = true
			p.OwnerCrossSigned = false
			p.Master = ""
			delete(s.response, "master_keys")
			delete(s.response, "self_signing_keys")
		}, true},
		{"changed master", func(s *fixture, _ *LegacyPin) {
			replacement := pub(ed25519.NewKeyFromSeed(bytes.Repeat([]byte{9}, ed25519.SeedSize)))
			m := s.response["master_keys"].(map[string]any)[user].(map[string]any)
			m["keys"] = map[string]any{"ed25519:" + replacement: replacement}
		}, false},
		{"unapproved newly visible master", func(_ *fixture, p *LegacyPin) {
			p.DirectlyVerified = true
			p.OwnerCrossSigned = false
			p.Master = ""
		}, false},
		{"identity key changed with valid fresh device signatures", func(s *fixture, _ *LegacyPin) {
			s.keys["keys"].(map[string]any)["curve25519:"+device] = base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{8}, 32))
			signWith(t, s.keys, device, s.sign)
			signWith(t, s.keys, pub(s.self), s.self)
		}, false},
		{"device signing key changed with valid signatures", func(s *fixture, _ *LegacyPin) {
			newKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{6}, ed25519.SeedSize))
			s.keys["keys"].(map[string]any)["ed25519:"+device] = pub(newKey)
			signWith(t, s.keys, device, newKey)
			signWith(t, s.keys, pub(s.self), s.self)
		}, false},
		{"cross-signature missing", func(s *fixture, _ *LegacyPin) {
			delete(s.keys["signatures"].(map[string]any)[user].(map[string]any), "ed25519:"+pub(s.self))
		}, false},
		{"no legacy trust", func(_ *fixture, p *LegacyPin) { p.OwnerCrossSigned = false }, false},
		{"missing legacy curve key", func(_ *fixture, p *LegacyPin) { p.Identity = "" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testFixture(t)
			p := LegacyPin{User: user, Device: device, Master: s.validated.MasterKey, Signing: pub(s.sign),
				Identity: s.keys["keys"].(map[string]any)["curve25519:"+device].(string), OwnerCrossSigned: true}
			tc.change(&s, &p)
			record, result, err := VerifyLegacyPin(p, enc(t, s.response))
			if tc.ok {
				if err != nil || !result.Proof.Confirmed || record.User != user || record.DirectlyVerified != p.DirectlyVerified {
					t.Fatal("rejected exact proved pin", err)
				}
			} else if !errors.Is(err, ErrUntrusted) || result.Proof.Confirmed || len(record.SignedDevice) != 0 {
				t.Fatal("returned partial or unauthorized pin", err)
			}
		})
	}
}
