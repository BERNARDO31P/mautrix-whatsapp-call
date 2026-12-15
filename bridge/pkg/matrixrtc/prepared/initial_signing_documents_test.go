package prepared

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/canonicaljson"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/id"
)

func TestInitialSigningDocumentsAreBoundToTheNewOlmAccount(t *testing.T) {
	who := focus.DeviceInboxIdentity{Homeserver: "https://matrix.example.invalid", User: "@ghost:example.invalid", Device: "GO_NEW"}
	draft, err := newInitialKeyDraft(who)
	if err != nil {
		t.Fatal(err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	enc := base64.RawStdEncoding
	masterPub := draft.Public[initialKeyTypes[0]]
	master, err := enc.DecodeString(masterPub)
	if err != nil {
		t.Fatal(err)
	}
	pin := Pin{User: who.User, Device: who.Device, Signing: [32]byte(pub), Master: [32]byte(master)}
	signer := func(doc mautrix.CrossSigningKeys) (string, error) {
		b, err := canonicaljson.Marshal(doc)
		if err != nil {
			return "", err
		}
		return enc.EncodeToString(ed25519.Sign(priv, b)), nil
	}
	seen, err := draft.InitialSigningDocuments(who, pin, signer)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := draft.InitialSigningDocuments(who, pin, signer)
	if err != nil {
		t.Fatal(err)
	}
	a, err := json.Marshal(seen)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(replay)
	if err != nil || string(a) != string(b) || seen.Auth != nil {
		t.Fatal("draft changed signatures or injected authentication")
	}
	for _, i := range []struct {
		doc            mautrix.CrossSigningKeys
		signer, public string
	}{
		{seen.Master, who.Device, enc.EncodeToString(pub)},
		{seen.SelfSigning, masterPub, masterPub},
		{seen.UserSigning, masterPub, masterPub},
	} {
		ok, e := signatures.VerifySignatureJSON(i.doc, id.UserID(who.User), i.signer, id.Ed25519(i.public))
		if e != nil || !ok {
			t.Fatal("wrong signing chain")
		}
	}
	replaced := pin
	replaced.Signing[0] ^= 1
	if _, err := draft.InitialSigningDocuments(who, replaced, signer); err == nil {
		t.Fatal("unexpected account signing key was accepted")
	}
	if _, err := draft.InitialSigningDocuments(who, pin, func(doc mautrix.CrossSigningKeys) (string, error) {
		doc.Keys[id.NewKeyID(id.KeyAlgorithmEd25519, "extra")] = "extra"
		return signer(doc)
	}); err == nil {
		t.Fatal("master callback changed the signed document")
	}
}

func TestInitialSigningReadbackRequiresFullExactRootAndOwnDevice(t *testing.T) {
	who := focus.DeviceInboxIdentity{Homeserver: "https://matrix.example.invalid", User: "@ghost:example.invalid", Device: "GO_NEW"}
	draft, err := newInitialKeyDraft(who)
	if err != nil {
		t.Fatal(err)
	}
	account := crypto.NewOlmAccount()
	signing, curve, err := account.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	enc := base64.RawStdEncoding
	decode := func(s string) [32]byte {
		p, e := enc.Strict().DecodeString(s)
		if e != nil || len(p) != 32 {
			t.Fatal("unexpected public key")
		}
		return [32]byte(p)
	}
	pin := Pin{User: who.User, Device: who.Device, Signing: decode(signing.String()), Identity: decode(curve.String()), Master: decode(draft.Public[initialKeyTypes[0]])}
	keys, err := draft.InitialSigningDocuments(who, pin, func(d mautrix.CrossSigningKeys) (string, error) { return account.SignJSON(d) })
	if err != nil {
		t.Fatal(err)
	}
	remote := map[string]any{
		"user_id": who.User, "device_id": who.Device,
		"keys":       map[string]string{"ed25519:" + who.Device: signing.String(), "curve25519:" + who.Device: curve.String()},
		"algorithms": []id.Algorithm{id.AlgorithmOlmV1, id.AlgorithmMegolmV1},
	}
	ownSig, err := account.SignJSON(remote)
	if err != nil {
		t.Fatal(err)
	}
	remote["signatures"] = signatures.NewSingleSignature(id.UserID(who.User), id.KeyAlgorithmEd25519, who.Device, ownSig)
	initial := map[string]any{
		"device_keys":       map[string]any{who.User: map[string]any{who.Device: remote}},
		"master_keys":       map[string]mautrix.CrossSigningKeys{who.User: keys.Master},
		"self_signing_keys": map[string]mautrix.CrossSigningKeys{who.User: keys.SelfSigning},
		"user_signing_keys": map[string]mautrix.CrossSigningKeys{who.User: keys.UserSigning},
	}
	for _, tc := range []struct {
		name, field string
		replacement any
		accept      bool
	}{
		{"exact", "", nil, true},
		{"backup signer missing", "user_signing_keys", map[string]any{}, false},
		{"malformed device", "device_keys", nil, false},
		{"other root", "master_keys", map[string]any{"@intruder:example.invalid": keys.Master}, false},
		{"substituted usage", "user_signing_keys", map[string]any{who.User: keys.SelfSigning}, false},
		{"federation failure", "failures", map[string]any{"example.invalid": struct{}{}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := make(map[string]any)
			for k, v := range initial {
				result[k] = v
			}
			if tc.field != "" {
				result[tc.field] = tc.replacement
			}
			response, e := json.Marshal(result)
			if e != nil {
				t.Fatal(e)
			}
			e = draft.ConfirmInitialSigningDocuments(who, pin, response)
			if (e == nil) != tc.accept {
				t.Fatalf("wrong readback outcome: %v", e)
			}
		})
	}
}
