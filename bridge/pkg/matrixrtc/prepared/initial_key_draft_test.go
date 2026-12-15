package prepared

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

func TestInitialKeyDraftUsesExistingMatrixRecoveryFormat(t *testing.T) {
	who := focus.DeviceInboxIdentity{Homeserver: "https://matrix.example.invalid", User: "@ghost:example.invalid", Device: "GO_NEW"}
	original, err := newInitialKeyDraft(who)
	if err != nil {
		t.Fatal(err)
	}
	s := fmt.Sprintf("%+v %#v %q %v", original, original, original, &original)
	if original.Recovery == "" || strings.Contains(s, original.Recovery) || strings.Contains(s, original.KeyID) {
		t.Fatal("sensitive bootstrap record appeared in formatting")
	}
	persisted, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	restore := func() InitialKeyDraft {
		var loaded InitialKeyDraft
		if strictjson.Decode(persisted, &loaded, true) != nil {
			t.Fatal("persisted shape changed")
		}
		return loaded
	}
	loaded := restore()
	if loaded.Validate(who) != nil || loaded.Public[initialKeyTypes[0]] != original.Public[initialKeyTypes[0]] {
		t.Fatal("original identity could not be reloaded")
	}
	meta, err := json.Marshal(loaded.Metadata)
	if err != nil {
		t.Fatal(err)
	}
	secret, err := json.Marshal(loaded.Secrets[initialKeyTypes[1]])
	if err != nil {
		t.Fatal(err)
	}
	seed, err := recoverSelfSigning(loaded.KeyID, meta, secret, RecoveryCredential{Kind: RecoveryKey, Secret: loaded.Recovery})
	defer clear(seed)
	if err != nil || len(seed) != 32 {
		t.Fatal("existing Matrix recovery could not open a fresh draft")
	}
	for _, tc := range []struct {
		name   string
		mutate func(*InitialKeyDraft)
	}{
		{"different identity", func(d *InitialKeyDraft) { d.Device = "ANOTHER" }},
		{"wrong recovery key", func(d *InitialKeyDraft) { d.Recovery = "wrong key" }},
		{"duplicate public keys", func(d *InitialKeyDraft) { d.Public[initialKeyTypes[0]] = d.Public[initialKeyTypes[1]] }},
		{"secret swapped across event types", func(d *InitialKeyDraft) { d.Secrets[initialKeyTypes[0]] = d.Secrets[initialKeyTypes[1]] }},
		{"metadata mutated", func(d *InitialKeyDraft) { d.Metadata.IV = "unexpected" }},
		{"unknown extra secret", func(d *InitialKeyDraft) { d.Secrets["m.extra"] = d.Secrets[initialKeyTypes[0]] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := restore()
			tc.mutate(&bad)
			if !errors.Is(bad.Validate(who), ErrInitialKeyDraft) {
				t.Fatal("tampered bootstrap draft was accepted")
			}
		})
	}
}
