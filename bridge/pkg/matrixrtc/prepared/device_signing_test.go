package prepared

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/crypto/ssss"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type provisionFixture struct {
	pin                                                          Pin
	store                                                        *crypto.MemoryStore
	auth                                                         *focus.Authorization
	recovery                                                     RecoveryCredential
	uploads, queries, ssReads                                    int
	applySignature, ambiguous, wrongDevice, wrongRoot, wrongSeed bool
	deviceMissing, deviceUploadIsAmbiguous, applyDevice          bool
	publicUploads                                                int
	beforePublicUpload                                           func(json.RawMessage)
	otkCount                                                     int
	otkUploadAmbiguous, applyOTKs                                bool
	otkUploads                                                   []map[string]json.RawMessage
	beforeOTKUpload                                              func(map[string]json.RawMessage)
	syncReply                                                    func(*http.Request) (*http.Response, error)
	extraHTTP                                                    func(*http.Request) (*http.Response, error)
}

func recoveryProvisionFixture(t *testing.T, passphrase bool) *provisionFixture {
	t.Helper()
	account, pin, _ := exampleAccount(t)
	pub, master, e := ed25519.GenerateKey(nil)
	if e != nil {
		t.Fatal(e)
	}
	selfPub, self, e := ed25519.GenerateKey(nil)
	if e != nil {
		t.Fatal(e)
	}
	pin.Master = [32]byte(pub)
	ef := base64.RawStdEncoding.EncodeToString
	masterID, selfID := ef(pub), ef(selfPub)
	root := map[string]any{"user_id": pin.User, "usage": []string{"master"}, "keys": map[string]string{"ed25519:" + masterID: masterID}}
	selfDoc := map[string]any{"user_id": pin.User, "usage": []string{"self_signing"}, "keys": map[string]string{"ed25519:" + selfID: selfID}}
	selfData, e := canonicaljson.Marshal(selfDoc)
	if e != nil {
		t.Fatal(e)
	}
	selfDoc["signatures"] = map[string]map[string]string{pin.User: {"ed25519:" + masterID: ef(ed25519.Sign(master, selfData))}}
	algorithms := []id.Algorithm{id.AlgorithmMegolmV1, id.AlgorithmOlmV1}
	device := map[string]any{"user_id": pin.User, "device_id": pin.Device, "algorithms": algorithms, "keys": map[string]string{
		"ed25519:" + pin.Device: ef(pin.Signing[:]), "curve25519:" + pin.Device: ef(pin.Identity[:]),
	}}
	localSig, e := account.SignJSON(device)
	if e != nil {
		t.Fatal(e)
	}
	observed := map[string]map[string]string{pin.User: {"ed25519:" + pin.Device: localSig}}
	device["signatures"] = observed
	phrase := ""
	if passphrase {
		phrase = "synthetic recovery fixture only"
	}
	key, e := ssss.NewKey(phrase)
	if e != nil {
		t.Fatal(e)
	}
	key.ID = "existing/a+b=="
	secret := key.Encrypt(event.AccountDataCrossSigningSelf.Type, self.Seed())
	f := &provisionFixture{pin: pin, store: crypto.NewMemoryStore(nil), recovery: RecoveryCredential{Kind: RecoveryKey, Secret: key.RecoveryKey()}, applySignature: true}
	if passphrase {
		f.recovery = RecoveryCredential{Kind: RecoveryPassphrase, Secret: phrase}
	}
	if e = f.store.PutAccount(context.Background(), account); e != nil {
		t.Fatal(e)
	}
	policy, e := focus.NewLocalPolicy("matrix.example.invalid")
	if e != nil {
		t.Fatal(e)
	}
	f.auth, e = focus.NewAuthorization("https://matrix.example.invalid", "synthetic-provisioning-token", policy, networkStub(func(req *http.Request) (*http.Response, error) {
		token := req.Header.Get("Authorization")
		unauthenticatedVersion := req.Method == "GET" && req.URL.Path == "/_matrix/client/versions" && token == ""
		if req.URL.Host != "matrix.example.invalid" || (token != "Bearer synthetic-provisioning-token" && !unauthenticatedVersion) || req.GetBody != nil {
			t.Fatal("provisioner escaped pinned host or retry policy")
		}
		reply := func(object any) (*http.Response, error) {
			b, e := json.Marshal(object)
			if e != nil {
				t.Fatal(e)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(b)))}, nil
		}
		switch req.Method + " " + req.URL.Path {
		case "GET /_matrix/client/v3/account/whoami":
			return reply(map[string]string{"user_id": pin.User, "device_id": pin.Device})
		case "POST /_matrix/client/v3/keys/query":
			f.queries++
			var ask struct {
				Keys map[string][]string `json:"device_keys"`
			}
			if e = json.NewDecoder(req.Body).Decode(&ask); e != nil || len(ask.Keys) != 1 || len(ask.Keys[pin.User]) != 1 || ask.Keys[pin.User][0] != pin.Device {
				t.Fatal("query did not select exact own device")
			}
			devices := map[string]any{}
			sendDevice := device
			if f.wrongDevice {
				sendDevice = map[string]any{"user_id": pin.User, "device_id": pin.Device, "algorithms": algorithms, "keys": map[string]string{
					"ed25519:" + pin.Device: ef(pin.Signing[:]), "curve25519:" + pin.Device: ef(pub),
				}, "signatures": observed}
			}
			sendRoot := root
			if f.wrongRoot {
				sendRoot = map[string]any{"user_id": pin.User, "usage": []string{"master"}, "keys": map[string]string{"ed25519:" + selfID: selfID}}
			}
			if !f.deviceMissing {
				devices[pin.User] = map[string]any{pin.Device: sendDevice}
			}
			return reply(map[string]any{"device_keys": devices,
				"master_keys": map[string]any{pin.User: sendRoot}, "self_signing_keys": map[string]any{pin.User: selfDoc}})
		case "POST /_matrix/client/v4/sync", "POST /_matrix/client/unstable/org.matrix.simplified_msc3575/sync":
			if f.syncReply != nil {
				return f.syncReply(req)
			}
			t.Fatal("unexpected sync during capability verification")
			return nil, nil
		case "POST /_matrix/client/v3/keys/upload":
			var body map[string]json.RawMessage
			if e = json.NewDecoder(req.Body).Decode(&body); e != nil {
				t.Fatal("could not decode the scoped key upload")
			}
			answer := func() (*http.Response, error) {
				return reply(map[string]any{"one_time_key_counts": map[string]int{"signed_curve25519": f.otkCount}})
			}
			if len(body) == 0 {
				return answer()
			}
			if len(body) == 1 && body["one_time_keys"] != nil {
				var keys map[string]json.RawMessage
				if json.Unmarshal(body["one_time_keys"], &keys) != nil || len(keys) == 0 {
					t.Fatal("expected real one-time keys")
				}
				if f.beforeOTKUpload != nil {
					f.beforeOTKUpload(keys)
				}
				f.otkUploads = append(f.otkUploads, keys)
				if f.applyOTKs {
					f.otkCount += len(keys)
				}
				if f.otkUploadAmbiguous {
					return nil, fmt.Errorf("fixture lost one-time key upload response")
				}
				return answer()
			}
			f.publicUploads++
			if len(body) != 1 || body["device_keys"] == nil {
				t.Fatal("unexpected key operation")
			}
			if f.beforePublicUpload != nil {
				f.beforePublicUpload(body["device_keys"])
			}
			if f.applyDevice {
				if e = json.Unmarshal(body["device_keys"], &device); e != nil {
					t.Fatal(e)
				}
				var signed struct {
					Signatures map[string]map[string]string `json:"signatures"`
				}
				if e = json.Unmarshal(body["device_keys"], &signed); e != nil {
					t.Fatal(e)
				}
				observed = signed.Signatures
				device["signatures"] = observed
				f.deviceMissing = false
			}
			if f.deviceUploadIsAmbiguous {
				return nil, fmt.Errorf("fixture lost the public key upload response")
			}
			return answer()
		case "GET /_matrix/client/v3/user/" + pin.User + "/account_data/m.secret_storage.default_key":
			f.ssReads++
			return reply(map[string]string{"key": key.ID})
		case "GET /_matrix/client/v3/user/" + pin.User + "/account_data/m.secret_storage.key." + key.ID:
			f.ssReads++
			if !strings.HasSuffix(req.URL.EscapedPath(), "m.secret_storage.key.existing%2Fa+b==") {
				t.Fatalf("SSSS ID not confined to one path segment: %s", req.URL.EscapedPath())
			}
			return reply(key.Metadata)
		case "GET /_matrix/client/v3/user/" + pin.User + "/account_data/" + event.AccountDataCrossSigningSelf.Type:
			f.ssReads++
			chosen := secret
			if f.wrongSeed {
				chosen = key.Encrypt(event.AccountDataCrossSigningSelf.Type, master.Seed())
			}
			return reply(ssss.EncryptedAccountDataEventContent{Encrypted: map[string]ssss.EncryptedKeyData{key.ID: chosen}})
		case "POST /_matrix/client/v3/keys/signatures/upload":
			f.uploads++
			var body map[string]map[string]json.RawMessage
			if e = json.NewDecoder(req.Body).Decode(&body); e != nil || len(body) != 1 || len(body[pin.User]) != 1 {
				t.Fatal("signature upload includes an extra user/device")
			}
			doc := body[pin.User][pin.Device]
			ok, e := signatures.VerifySignatureJSON(doc, id.UserID(pin.User), selfID, id.Ed25519(selfID))
			if e != nil || !ok {
				t.Fatal("existing recovered self signing seed did not sign exact own device")
			}
			var result struct {
				Sigs map[string]map[string]string `json:"signatures"`
			}
			if json.Unmarshal(doc, &result) != nil || len(result.Sigs) != 1 || len(result.Sigs[pin.User]) != 1 {
				t.Fatal("upload includes unrelated signatures")
			}
			if f.applySignature {
				observed[pin.User]["ed25519:"+selfID] = result.Sigs[pin.User]["ed25519:"+selfID]
			}
			if f.ambiguous {
				return nil, fmt.Errorf("fixture dropped the write response")
			}
			return reply(map[string]any{"failures": map[string]any{}})
		}
		if f.extraHTTP != nil {
			return f.extraHTTP(req)
		}
		t.Fatalf("unexpected provisioning API %s %s", req.Method, req.URL.Path)
		return nil, nil
	}))
	if e != nil {
		t.Fatal(e)
	}
	return f
}

func TestGoPreparedDeviceCrossSignsWithExistingRecoveryAndConfirmsAfterLostResponse(t *testing.T) {
	for _, pass := range []bool{false, true} {
		t.Run(fmt.Sprint(pass), func(t *testing.T) {
			f := recoveryProvisionFixture(t, pass)
			f.ambiguous = true
			saved, proof, e := CrossSignUploadedDevice(context.Background(), f.auth, f.store, fixtureLease(true), f.pin, f.recovery)
			if e != nil || !saved.OwnerCrossSigned || proof.Proof.SigningKey != f.pin.Signing || proof.Proof.IdentityKey != f.pin.Identity ||
				!proof.Proof.Confirmed || f.uploads != 1 || f.queries != 2 || f.ssReads != 3 {
				t.Fatalf("could not confirm existing recovery after ambiguous write: %v", e)
			}
			saved, _, e = CrossSignUploadedDevice(context.Background(), f.auth, f.store, fixtureLease(true), f.pin, f.recovery)
			if e != nil || !saved.OwnerCrossSigned || f.uploads != 1 {
				t.Fatal("retry blindly repeated an already-confirmed upload")
			}
		})
	}
}

func TestGoPreparedDeviceNeverOverwritesRootOrSignsWrongDeviceOrSeed(t *testing.T) {
	for _, option := range []string{"wrong-root", "wrong-device", "other-seed", "wrong-recovery", "unconfirmed-write"} {
		t.Run(option, func(t *testing.T) {
			f := recoveryProvisionFixture(t, false)
			switch option {
			case "wrong-root":
				f.wrongRoot = true
			case "wrong-device":
				f.wrongDevice = true
			case "other-seed":
				f.wrongSeed = true
			case "wrong-recovery":
				f.recovery.Secret = "bad synthetic recovery key"
			case "unconfirmed-write":
				f.applySignature = false
			}
			saved, proof, e := CrossSignUploadedDevice(context.Background(), f.auth, f.store, fixtureLease(true), f.pin, f.recovery)
			if e == nil || saved.OwnerCrossSigned || proof.Proof.Confirmed {
				t.Fatal("unverified state treated as ready")
			}
			if option == "unconfirmed-write" {
				if !errors.Is(e, ErrExistingRecovery) || f.uploads != 1 || f.queries != 2 {
					t.Fatal("unconfirmed upload was not reconciled")
				}
			} else if f.uploads != 0 {
				t.Fatal("invalid existing authority caused a mutation")
			}
			if (option == "wrong-root" || option == "wrong-device") && f.ssReads != 0 {
				t.Fatal("fetched recovery secret before owner/device proof")
			}
		})
	}
}

func TestNativeRecoveryCredentialUsesOnlyAnAuthenticatedKeyOrPassphrase(t *testing.T) {
	for _, pass := range []bool{false, true} {
		t.Run(fmt.Sprint(pass), func(t *testing.T) {
			f := recoveryProvisionFixture(t, pass)
			recovery := f.recovery
			recovery.Kind = RecoveryExistingCredential
			_, proof, e := CrossSignUploadedDevice(context.Background(), f.auth, f.store, fixtureLease(true), f.pin, recovery)
			if e != nil || !proof.Proof.Confirmed || f.uploads != 1 {
				t.Fatal("authenticated native-format recovery did not cross-sign the separate target:", e)
			}
		})
	}
}
