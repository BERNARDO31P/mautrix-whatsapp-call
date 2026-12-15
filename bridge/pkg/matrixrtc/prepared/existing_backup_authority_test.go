package prepared

import (
	"encoding/json"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix/id"
)

func TestExistingBackupAuthorityRequiresTheOriginalPrivateRecoveryKey(t *testing.T) {
	who := focus.DeviceInboxIdentity{Homeserver: "https://matrix.example.invalid", User: "@ghost:example.invalid", Device: "GO"}
	draft, e := newInitialKeyDraft(who)
	if e != nil {
		t.Fatal(e)
	}
	md, e := json.Marshal(draft.Metadata)
	if e != nil {
		t.Fatal(e)
	}
	encrypted, e := json.Marshal(draft.BackupSecret)
	if e != nil {
		t.Fatal(e)
	}
	pin := Pin{User: who.User, Device: who.Device, Master: [32]byte{1}}
	// A native/older client need not place the cross-signing signature
	// on auth_data when this client knows the original private key.
	response := func(public, version, algorithm string) []byte {
		r, e := json.Marshal(map[string]any{"algorithm": algorithm, "auth_data": map[string]any{"public_key": public}, "version": version})
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	correct := response(draft.BackupPublic, "12", string(id.KeyBackupAlgorithmMegolmBackupV1))
	credential := RecoveryCredential{Kind: RecoveryKey, Secret: draft.Recovery}
	valid, e := ImportExistingBackupAuthority(who, pin, draft.KeyID, md, encrypted, credential, correct)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = valid.Observe(who, pin, response(draft.BackupPublic, "new-version", string(id.KeyBackupAlgorithmMegolmBackupV1))); e == nil {
		t.Fatal("same public key outside the recovered version was accepted")
	}
	for name, raw := range map[string][]byte{
		"wrong-key":       response(draft.Public["m.cross_signing.master"], "12", string(id.KeyBackupAlgorithmMegolmBackupV1)),
		"wrong-algorithm": response(draft.BackupPublic, "12", "untrusted"),
	} {
		t.Run(name, func(t *testing.T) {
			if _, e := ImportExistingBackupAuthority(who, pin, draft.KeyID, md, encrypted, credential, raw); e == nil {
				t.Fatal("wrong backup accepted")
			}
		})
	}
	credential.Secret = "wrong"
	if _, e := ImportExistingBackupAuthority(who, pin, draft.KeyID, md, encrypted, credential, correct); e == nil {
		t.Fatal("server alone established recovery trust")
	}
}
