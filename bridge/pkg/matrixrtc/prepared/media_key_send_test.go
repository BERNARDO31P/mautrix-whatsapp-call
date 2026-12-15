package prepared

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type faultedOlmRatchet struct {
	crypto.Store
	fail bool
}

func (s *faultedOlmRatchet) UpdateSession(ctx context.Context, id id.SenderKey, session *crypto.OlmSession) error {
	if s.fail {
		return errors.New("fixture durable ratchet write failed")
	}
	return s.Store.UpdateSession(ctx, id, session)
}

func TestSendPreparedMediaKeyUsesRealOlmAndOneConfirmedDevice(t *testing.T) {
	ctx := context.Background()
	own, p, ownProof := exampleAccount(t)
	remote := crypto.NewOlmAccount()
	remoteSign, remoteCurve, err := remote.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	ownSign, ownCurve, err := own.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	if err = remote.Internal.GenOneTimeKeys(1); err != nil {
		t.Fatal(err)
	}
	otks, err := remote.Internal.OneTimeKeys()
	if err != nil || len(otks) != 1 {
		t.Fatal("fixture OTK failure")
	}
	var oneTime id.Curve25519
	for _, v := range otks {
		oneTime = v
	}
	const device id.DeviceID = "REMOTE"
	cs := crypto.NewMemoryStore(nil)
	if err = cs.PutAccount(ctx, own); err != nil {
		t.Fatal(err)
	}
	if err = cs.PutDevice(ctx, fixtureOther, &id.Device{UserID: fixtureOther, DeviceID: device, SigningKey: remoteSign, IdentityKey: remoteCurve, Trust: id.TrustStateVerified}); err != nil {
		t.Fatal(err)
	}
	client, err := mautrix.NewClient("https://matrix.example.invalid", id.UserID(p.User), "fixture-device-token")
	if err != nil {
		t.Fatal(err)
	}
	client.DeviceID = id.DeviceID(p.Device)
	policy, err := focus.NewLocalPolicy("matrix.example.invalid")
	if err != nil {
		t.Fatal(err)
	}
	sends, claims := 0, 0
	invalidSignature := true
	signedPayload, err := canonicaljson.Marshal(map[string]string{"key": oneTime.String()})
	if err != nil {
		t.Fatal(err)
	}
	encodedSig, err := remote.Internal.Sign(signedPayload)
	if err != nil {
		t.Fatal(err)
	}

	material := bytes.Repeat([]byte{0x28}, 32)
	api, err := focus.NewAuthorization(client.HomeserverURL.String(), client.AccessToken, policy, networkStub(func(req *http.Request) (*http.Response, error) {
		reply := func(body string) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		}
		if req.URL.Path == "/_matrix/client/v3/account/whoami" {
			return reply(fmt.Sprintf(`{"user_id":%q,"device_id":%q}`, p.User, p.Device))
		}
		if req.URL.Path == "/_matrix/client/v3/keys/query" {
			var ask struct {
				DeviceKeys map[string]json.RawMessage `json:"device_keys"`
			}
			if err := json.NewDecoder(req.Body).Decode(&ask); err != nil || len(ask.DeviceKeys) != 1 || ask.DeviceKeys[p.User] == nil {
				t.Fatal("SDK tried to refresh an unapproved device identity")
			}
			return reply(`{"device_keys":{}}`)
		}
		if req.URL.Path == "/_matrix/client/v3/keys/claim" {
			claims++
			var ask struct {
				Keys map[id.UserID]map[id.DeviceID]string `json:"one_time_keys"`
			}
			if err := json.NewDecoder(req.Body).Decode(&ask); err != nil || len(ask.Keys) != 1 || len(ask.Keys[fixtureOther]) != 1 || ask.Keys[fixtureOther][device] != "signed_curve25519" {
				t.Fatal("OTK claim selected any unapproved device")
			}
			sig := string(encodedSig)
			if invalidSignature {
				sig = strings.Repeat("A", 86)
			}
			response, _ := json.Marshal(map[string]any{"one_time_keys": map[id.UserID]any{fixtureOther: map[id.DeviceID]any{
				device: map[string]any{"signed_curve25519:fixture": map[string]any{"key": oneTime.String(),
					"signatures": map[id.UserID]map[string]string{fixtureOther: {"ed25519:" + string(device): sig}}}},
			}}})
			return reply(string(response))
		}
		if req.URL.Host != "matrix.example.invalid" || req.Method != "PUT" || !strings.HasPrefix(req.URL.Path, "/_matrix/client/v3/sendToDevice/m.room.encrypted/") {
			t.Fatalf("prepared media sender used unexpected endpoint: %s", req.URL.Path)
		}
		sends++
		var r struct {
			Messages map[id.UserID]map[id.DeviceID]event.EncryptedEventContent `json:"messages"`
		}
		if err = json.NewDecoder(req.Body).Decode(&r); err != nil || len(r.Messages) != 1 || len(r.Messages[fixtureOther]) != 1 {
			t.Fatal("Olm route exposed unapproved recipients")
		}
		encrypted := r.Messages[fixtureOther][device]
		if encrypted.Algorithm != id.AlgorithmOlmV1 || encrypted.SenderKey != ownCurve || len(encrypted.OlmCiphertext) != 1 {
			t.Fatal("body was not purpose-bound Olm ciphertext")
		}
		payload := encrypted.OlmCiphertext[remoteCurve]
		peerSession, err := remote.Internal.NewInboundSessionFrom(&ownCurve, payload.Body)
		if err != nil {
			t.Fatal(err)
		}
		plain, err := peerSession.Decrypt(payload.Body, payload.Type)
		if err != nil {
			t.Fatal(err)
		}
		var actual crypto.DecryptedOlmEvent
		if err = json.Unmarshal(plain, &actual); err != nil || actual.Recipient != fixtureOther || actual.RecipientKeys.Ed25519 != remoteSign ||
			actual.Keys.Ed25519 != ownSign || actual.Type.Type != "m.rtc.encryption_key" {
			t.Fatal("real Olm receiver did not match pinned identity")
		}
		sender := mediakey.Binding{Room: string(fixtureRoom), Slot: "m.call#room", User: p.User, Device: p.Device, Member: "local-join",
			Format: membership.MSC, JoinEpoch: 1, DeviceKind: membership.Decrypted}
		key, err := mediakey.DecodeInbound(sender, mediakey.Receipt{Type: actual.Type.Type, Sender: p.User, Device: p.Device,
			Encrypted: true, Confirmed: true, JoinEpoch: 1, Sequence: 1}, actual.Content.VeryRaw)
		if err != nil || key.Index() != 255 {
			t.Fatalf("scope did not carry an index-255 MatrixRTC key: %v", err)
		}
		return reply("{}")
	}))
	if err != nil {
		t.Fatal(err)
	}
	fault := &faultedOlmRatchet{Store: cs}
	machine, err := LoadVerified(ctx, client, api, fault, mautrix.NewMemoryStateStore().(crypto.StateStore), fixtureLease(true), p, ownProof)
	if err != nil {
		t.Fatal(err)
	}
	defer machine.Destroy()
	local := mediakey.Binding{Room: string(fixtureRoom), Slot: "m.call#room", User: p.User, Device: p.Device, Member: "local-join", Format: membership.MSC, JoinEpoch: 1, DeviceKind: membership.Decrypted}
	peer := local
	peer.User, peer.Device, peer.Member, peer.JoinEpoch = string(fixtureOther), string(device), "remote-join", 2
	scope, err := mediakey.NewScope(local, 0, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Close()
	if err = scope.AdmitPeer(peer); err != nil {
		t.Fatal(err)
	}
	pending, err := scope.PrepareLocal(255, material)
	if err != nil {
		t.Fatal(err)
	}
	decode := func(value string) [32]byte {
		raw, err := base64.RawStdEncoding.DecodeString(value)
		if err != nil || len(raw) != 32 {
			t.Fatal("fixture public key invalid")
		}
		return [32]byte(raw)
	}
	req := MediaKeyDelivery{Local: local, Remote: peer, Index: 255, Material: material, Change: pending,
		Device:        admission.DeviceProof{User: peer.User, Device: peer.Device, SigningKey: decode(remoteSign.String()), IdentityKey: decode(remoteCurve.String()), Confirmed: true},
		StableKeyType: true, Current: func() bool { return true }}
	wrong := req
	wrong.Index = 0
	if err = SendPreparedMediaKey(ctx, machine, api, fixtureLease(true), p, scope, wrong); !errors.Is(err, ErrStaleKeyDelivery) || sends != 0 {
		t.Fatal("wrong staged key was sent")
	}
	if err = SendPreparedMediaKey(ctx, machine, api, fixtureLease(true), p, scope, req); !errors.Is(err, ErrStaleKeyDelivery) || sends != 0 || claims != 1 {
		t.Fatal("unsigned one-time key produced a usable Olm session")
	}
	invalidSignature = false
	fault.fail = true
	if err = SendPreparedMediaKey(ctx, machine, api, fixtureLease(true), p, scope, req); !errors.Is(err, ErrOlmRatchetWrite) || sends != 0 || claims != 2 {
		t.Fatal("non-durable outgoing ratchet permitted a key send")
	}
	fault.fail = false
	if err = SendPreparedMediaKey(ctx, machine, api, fixtureLease(true), p, scope, req); err != nil || sends != 1 || claims != 2 {
		t.Fatalf("scoped Olm delivery failed: %v", err)
	}
	if _, err = scope.CurrentOutbound(); !errors.Is(err, mediakey.ErrMissingKey) {
		t.Fatal("delivery activated the frame key on its own")
	}
	scope.RetirePeer(peer)
	if err = SendPreparedMediaKey(ctx, machine, api, fixtureLease(true), p, scope, req); !errors.Is(err, ErrStaleKeyDelivery) || sends != 1 {
		t.Fatal("retired recipient received a key")
	}
}
