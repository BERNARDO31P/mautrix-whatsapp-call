package workeripc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

type slotFixture struct {
	current        []json.RawMessage
	afterPut       func()
	putError       error
	received       int
	redacted       []string
	redactionError error
}

func (s *slotFixture) ReadRoomState(context.Context, string) ([]json.RawMessage, error) {
	return s.current, nil
}
func (s *slotFixture) PutOwnedRTCSlot(context.Context, string, string, string, bool) (string, error) {
	s.received++
	if s.afterPut != nil {
		s.afterPut()
	}
	return "$owned", s.putError
}
func (s *slotFixture) RedactOwnedRTCSlot(_ context.Context, _ string, event, _ string) error {
	s.redacted = append(s.redacted, event)
	return s.redactionError
}

func stateFixture(t *testing.T, req rtcwire.Message, event, owner, call, kind, status, encryption string) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(map[string]any{"type": kind, "event_id": event, "sender": owner, "state_key": req.SlotID,
		"content": map[string]any{"status": status, "application": map[string]string{"type": "m.call"},
			"encryption": map[string]string{"type": encryption}, focus.CallOwnershipField: call}})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func journalFixture(t *testing.T) (rtcwire.Message, *SlotJournal, string) {
	t.Helper()
	req := request("incoming", "slot-request")
	dir := filepath.Join(t.TempDir(), "owned-slots")
	j, err := OpenSlotJournal(dir, func(ghost string) bool { return ghost == req.GhostMXID })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close() })
	return req, j, dir
}

func TestAmbiguousIncomingSlotCreationRecoversOnlyExactNativeOwnerAfterRestart(t *testing.T) {
	ctx := context.Background()
	req, j, dir := journalFixture(t)
	missing := errors.New("write ack not delivered")
	backend := &slotFixture{current: []json.RawMessage{}, putError: missing}
	owned, err := j.PrepareIncomingSlot(ctx, backend, req, true, func() bool { return true })
	if !owned || !errors.Is(err, ErrSlotUnsettled) || backend.received != 1 {
		t.Fatal("unknown result did not retain owned operation")
	}
	name, _, _ := slotHash(req.RoomID, req.SlotID)
	raw, err := os.ReadFile(filepath.Join(dir, name))
	var shape map[string]json.RawMessage
	if err != nil || json.Unmarshal(raw, &shape) != nil || string(shape["slot_create_pending"]) != "true" || string(shape["call_id"]) != "\"slot-request\"" {
		t.Fatal("pending lease is not native Message format")
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSlotJournal(dir, func(ghost string) bool { return ghost == req.GhostMXID })
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err = reopened.Recover(ctx, backend, req.RoomID, req.SlotID, req.GhostMXID); !errors.Is(err, ErrSlotUnsettled) {
		t.Fatal("empty current state incorrectly proved unknown create settled")
	}
	backend.current = []json.RawMessage{stateFixture(t, req, "$foreign", "@other:example.invalid", req.CallID, focus.StableRTCSlot, "open", "m.per_member")}
	if err = reopened.Recover(ctx, backend, req.RoomID, req.SlotID, req.GhostMXID); !errors.Is(err, ErrSlotUnsettled) || len(backend.redacted) != 0 {
		t.Fatal("foreign slot was redacted")
	}
	backend.current = append(backend.current, stateFixture(t, req, "$owned", req.GhostMXID, req.CallID, focus.UnstableRTCSlot, "open", "m.per_member"))
	backend.redactionError = errors.New("cleanup result unknown")
	if err = reopened.Recover(ctx, backend, req.RoomID, req.SlotID, req.GhostMXID); err == nil || len(backend.redacted) != 1 || backend.redacted[0] != "$owned" {
		t.Fatal("exact owned state not reconciled before withdrawal")
	}
	rec, err := reopened.read(name)
	if err != nil || rec.Pending {
		t.Fatal("observation of exact state was not durably acknowledged")
	}
	backend.current = backend.current[:1]
	backend.redactionError = nil
	if err = reopened.Recover(ctx, backend, req.RoomID, req.SlotID, req.GhostMXID); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("settled lease remains")
	}
}

func TestIncomingSlotSafelyReusesStaticEncryptedStateAndRejectsOtherOwners(t *testing.T) {
	ctx := context.Background()
	req, j, _ := journalFixture(t)
	for _, tc := range []struct {
		owner     string
		mechanism string
		wantError bool
	}{
		{"", "m.per_member", false}, {"a-foreign-call", "m.per_member", true}, {"", "m.nothing", true},
	} {
		backend := &slotFixture{current: []json.RawMessage{stateFixture(t, req, "$static", "@admin:example.invalid", tc.owner, focus.StableRTCSlot, "open", tc.mechanism)}}
		owned, err := j.PrepareIncomingSlot(ctx, backend, req, true, func() bool { return true })
		if owned || backend.received != 0 || errors.Is(err, ErrSlotOccupied) != tc.wantError {
			t.Fatal("an existing slot was overwritten")
		}
	}
}

func TestSlotCreationRechecksEmptyAfterAsynchronousStateReadAndBeforeSend(t *testing.T) {
	req, j, _ := journalFixture(t)
	fixture := &slotFixture{current: []json.RawMessage{}}
	n := 0
	owned, err := j.PrepareIncomingSlot(context.Background(), fixture, req, false, func() bool {
		n++
		return n < 3 // initial, after read, after marker write
	})
	if owned || !errors.Is(err, ErrSlotUnsettled) || fixture.received != 0 {
		t.Fatal("revoked slot intent triggered network write")
	}
	name, _, _ := slotHash(req.RoomID, req.SlotID)
	if _, err = j.read(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("definitively unsent write blocked future slots")
	}
}
