package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

type fixtureReader struct {
	calls []focus.DeviceSyncRequest
	reply focus.DeviceDelta
	scope focus.DeviceInboxIdentity
}

func (f *fixtureReader) DeviceIdentity() focus.DeviceInboxIdentity { return f.scope }
func (f *fixtureReader) ReadDeviceDelta(_ context.Context, req focus.DeviceSyncRequest) (focus.DeviceDelta, error) {
	f.calls = append(f.calls, req)
	return f.reply, nil
}

const sample = ` { "type": "m.room.encrypted", "sender": "@other:example.invalid", "content": { "algorithm":"m.olm.v1.curve25519-aes-sha2", "ciphertext":{"a": {"body":"cipher","type":0} } }, "extra": "<> &" } `

func TestDeviceCursorAcknowledgesOnlyAfterDurableIdempotentApplyAcrossRestart(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "device-inbox")
	scope := Scope{Homeserver: "https://matrix.example.invalid", User: "@owner:example.invalid", Device: "D"}
	owner, err := Open(root, scope, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	server := &fixtureReader{
		scope: focus.DeviceInboxIdentity{Homeserver: scope.Homeserver, User: scope.User, Device: scope.Device},
		reply: focus.DeviceDelta{Position: "P", Next: "57", Events: []json.RawMessage{json.RawMessage(sample)}},
	}
	broken := errors.New("crypto durability barrier failed")
	var failedReceipt string
	err = owner.Step(ctx, server, true, 0, func(_ context.Context, receipt string, event json.RawMessage) error {
		failedReceipt = receipt
		return broken
	})
	if !errors.Is(err, broken) || len(server.calls) != 1 || server.calls[0].Since != "" || failedReceipt == "" {
		t.Fatal("server cursor advanced or receipt lost on failed apply")
	}
	if err = owner.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(root, scope, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	applied := 0
	apply := func(_ context.Context, receipt string, event json.RawMessage) error {
		applied++
		if receipt != failedReceipt || !strings.Contains(string(event), "m.room.encrypted") {
			t.Fatal("redelivery did not keep its exact durable identity")
		}
		return nil
	}
	if err = reopened.Step(ctx, server, true, 0, apply); err != nil || len(server.calls) != 1 || applied != 1 {
		t.Fatal("recovery acknowledged a page before committing")
	}
	server.reply = focus.DeviceDelta{Position: "Q", Next: "58", Events: []json.RawMessage{}}
	if err = reopened.Step(ctx, server, true, 0, apply); err != nil || len(server.calls) != 2 || server.calls[1].Since != "57" || applied != 1 {
		t.Fatal("committed cursor not used as acknowledgement")
	}
}

func TestEncryptedInboxDoesNotAdvanceWrongDeviceOrPlaintextPage(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "device-inbox")
	scope := Scope{Homeserver: "https://matrix.example.invalid", User: "@owner:example.invalid", Device: "D"}
	owner, err := Open(root, scope, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	server := &fixtureReader{
		scope: focus.DeviceInboxIdentity{Homeserver: scope.Homeserver, User: scope.User, Device: "wrong"},
		reply: focus.DeviceDelta{Position: "P", Next: "2", Events: []json.RawMessage{json.RawMessage(`{"type":"m.room_key","content":{}}`)}},
	}
	failApply := func(context.Context, string, json.RawMessage) error {
		t.Fatal("unsafe message reached application")
		return nil
	}
	if err = owner.Step(ctx, server, true, 0, failApply); !errors.Is(err, ErrInboxUnsettled) || len(server.calls) != 0 {
		t.Fatal("wrong device read attempted")
	}
	server.scope.Device = "D"
	if err = owner.Step(ctx, server, true, 0, failApply); !errors.Is(err, ErrInboxUnsettled) || len(server.calls) != 1 {
		t.Fatal("plaintext page acknowledged")
	}
	if err = owner.Step(ctx, server, true, 0, failApply); !errors.Is(err, ErrInboxUnsettled) || len(server.calls) != 2 || server.calls[1].Since != "" {
		t.Fatal("failed validation moved the cursor")
	}
}
