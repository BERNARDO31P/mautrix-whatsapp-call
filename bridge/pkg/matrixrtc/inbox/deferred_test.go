package inbox

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

func queuedEnvelope(sender, message string) json.RawMessage {
	key := base64.RawStdEncoding.EncodeToString(make([]byte, 32))
	return json.RawMessage(fmt.Sprintf(`{ "type":"m.room.encrypted", "sender":%q,
		"content": {"algorithm":"m.olm.v1.curve25519-aes-sha2", "sender_key":%q,
		"ciphertext": {"local": {"type":0, "body":%q}}} }`, sender, key, message))
}

func TestDeferredCiphertextKeepsOrderAndOriginalReceiptAcrossRestart(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "inbox")
	scope := Scope{Homeserver: "https://matrix.example.invalid", User: "@local:example.invalid", Device: "D"}
	server := &fixtureReader{scope: focus.DeviceInboxIdentity{Homeserver: scope.Homeserver, User: scope.User, Device: scope.Device}}
	owner, err := Open(root, scope, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	wait := errors.New("route not yet authorized")
	remote := "@peer:example.invalid"
	other := "@other:example.invalid"
	allowed := false
	routed := Deferral{
		WaitForRoute: func(e error) bool { return errors.Is(e, wait) },
		Candidate:    func(user, _ string) bool { return user != remote || allowed },
	}
	var firstReceipt string
	var applied []string
	apply := func(_ context.Context, receipt string, raw json.RawMessage) error {
		lane, _ := laneFor(raw)
		switch {
		case strings.Contains(string(raw), "first-message"):
			if firstReceipt == "" {
				firstReceipt = receipt
			}
			if receipt != firstReceipt {
				t.Fatal("changed receipt for deferred ciphertext")
			}
			if !allowed {
				return wait
			}
			applied = append(applied, "first")
		case strings.Contains(string(raw), "second-message"):
			if !allowed || lane.User != remote {
				t.Fatal("applied a later message before its sender lane was open")
			}
			applied = append(applied, "second")
		default:
			applied = append(applied, "other")
		}
		return nil
	}
	page := []json.RawMessage{queuedEnvelope(remote, "first-message"), queuedEnvelope(remote, "second-message"), queuedEnvelope(other, "unrelated-message")}
	server.reply = focus.DeviceDelta{Position: "p", Next: "1", Events: page}
	if err = owner.StepWithDeferral(ctx, server, true, 0, apply, routed); err != nil ||
		!reflect.DeepEqual(applied, []string{"other"}) {
		t.Fatalf("unrelated sender stalled or wrong delivery: %v %v", applied, err)
	}
	if info, e := os.Lstat(filepath.Join(root, deferredName)); e != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("deferred ciphertext not durably stored privately: %v", e)
	}
	if err = owner.Close(); err != nil {
		t.Fatal(err)
	}
	owner, err = Open(root, scope, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	server.reply = focus.DeviceDelta{Position: "q", Next: "1", Events: []json.RawMessage{}}
	if err = owner.StepWithDeferral(ctx, server, true, 0, apply, routed); err != nil || server.calls[1].Since != "1" ||
		!reflect.DeepEqual(applied, []string{"other"}) {
		t.Fatalf("retained ciphertext advanced without proof or lost its safe cursor: %v %v", applied, err)
	}
	allowed = true
	if err = owner.StepWithDeferral(ctx, server, true, 0, apply, routed); err != nil ||
		!reflect.DeepEqual(applied, []string{"other", "first", "second"}) {
		t.Fatalf("authorized replay was unordered: %v %v", applied, err)
	}
	if err = owner.StepWithDeferral(ctx, server, true, 0, apply, routed); err != nil || len(applied) != 3 {
		t.Fatal("settled ciphertext replayed again")
	}
}

func TestDeferredCiphertextDoesNotAcknowledgeOnFailedDurability(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "inbox")
	scope := Scope{Homeserver: "https://matrix.example.invalid", User: "@local:example.invalid", Device: "D"}
	server := &fixtureReader{
		scope: focus.DeviceInboxIdentity{Homeserver: scope.Homeserver, User: scope.User, Device: scope.Device},
		reply: focus.DeviceDelta{Position: "p", Next: "1", Events: []json.RawMessage{queuedEnvelope("@peer:example.invalid", "blocked")}},
	}
	owner, err := Open(root, scope, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	wait := errors.New("no route")
	disk := errors.New("injected journal commit failure")
	routed := Deferral{WaitForRoute: func(e error) bool { return errors.Is(e, wait) }, Candidate: func(_, _ string) bool { return false }}
	apply := func(context.Context, string, json.RawMessage) error {
		// The queue did not exist when it was opened. Creating a directory
		// makes the ciphertext's atomic rename fail before any cursor write.
		if e := os.Mkdir(filepath.Join(root, deferredName), 0700); e != nil {
			return errors.Join(disk, e)
		}
		return wait
	}
	if err = owner.StepWithDeferral(ctx, server, true, 0, apply, routed); err == nil {
		t.Fatal("queue failure was treated as durable success")
	}
	if _, err = os.Stat(filepath.Join(root, "cursor.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cursor advanced despite a queue failure: %v", err)
	}
	var page pending
	if err = owner.read("pending.json", &page); err != nil || page.Applied != 0 {
		t.Fatalf("uncommitted page was lost: %v", err)
	}
}
