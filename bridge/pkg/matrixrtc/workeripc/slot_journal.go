package workeripc

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

var (
	ErrSlotUnsettled = errors.New("MatrixRTC slot ownership remains unsettled")
	ErrSlotOccupied  = errors.New("MatrixRTC slot already has an incompatible owner or state")
)

const maxSlotLease = 24 * 1024

type SlotBackend interface {
	ReadRoomState(context.Context, string) ([]json.RawMessage, error)
	PutOwnedRTCSlot(context.Context, string, string, string, bool) (string, error)
	RedactOwnedRTCSlot(context.Context, string, string, string) error
}

var _ SlotBackend = (*focus.Authorization)(nil)

type slotRecord struct {
	rtcwire.Message
	Pending bool `json:"slot_create_pending,omitempty"`
}

// SlotJournal shares the native worker's owned-slots file naming and
// Message-shaped recovery record. The worker process must hold its active
// identity lease and a single journal per durable root; this is not a
// second interprocess ownership mechanism.
type SlotJournal struct {
	root   *os.Root
	live   func(ghost string) bool
	hashes [64]sync.Mutex
}

func OpenSlotJournal(directory string, live func(string) bool) (*SlotJournal, error) {
	if live == nil {
		return nil, ErrSlotUnsettled
	}
	if err := os.Mkdir(directory, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, ErrSlotUnsettled
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	check, err := root.Stat(".")
	if err != nil || !os.SameFile(info, check) {
		_ = root.Close()
		return nil, ErrSlotUnsettled
	}
	j := &SlotJournal{root: root, live: live}
	if err = j.sync(); err != nil {
		_ = root.Close()
		return nil, err
	}
	return j, nil
}

func (j *SlotJournal) Close() error {
	for i := range j.hashes {
		j.hashes[i].Lock()
	}
	defer func() {
		for i := range j.hashes {
			j.hashes[i].Unlock()
		}
	}()
	if j.root == nil {
		return nil
	}
	err := j.root.Close()
	j.root = nil
	return err
}

func slotHash(room, slot string) (string, uint8, error) {
	if !strings.HasPrefix(room, "!") || len(room) < 2 || len(room) > 512 ||
		!strings.HasPrefix(slot, "m.call#") || len(slot) <= len("m.call#") || len(slot) > 256 ||
		strings.ContainsAny(room+slot, "\x00\r\n") {
		return "", 0, ErrSlotUnsettled
	}
	sum := sha256.Sum256([]byte(room + "\x00" + slot))
	return hex.EncodeToString(sum[:]), sum[0] % 64, nil
}

func slotRequest(req rtcwire.Message) bool {
	return req.Type == "incoming" && req.MembershipFormat == "msc" && req.CallID != "" && len(req.CallID) <= 256 &&
		!strings.ContainsAny(req.CallID, "\x00\r\n") && strings.HasPrefix(req.GhostMXID, "@") && len(req.GhostMXID) <= 512 &&
		len(req.Data) == 0
}

func (j *SlotJournal) check(ghost string) error {
	if j.root == nil || !j.live(ghost) {
		return ErrSlotUnsettled
	}
	return nil
}

func (j *SlotJournal) sync() error {
	f, err := j.root.Open(".")
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (j *SlotJournal) read(name string) (slotRecord, error) {
	stat, err := j.root.Lstat(name)
	if err != nil {
		return slotRecord{}, err
	}
	if !stat.Mode().IsRegular() || stat.Mode().Perm()&0077 != 0 || stat.Size() > maxSlotLease {
		return slotRecord{}, ErrSlotUnsettled
	}
	f, err := j.root.Open(name)
	if err != nil {
		return slotRecord{}, err
	}
	defer f.Close()
	mounted, err := f.Stat()
	if err != nil || !os.SameFile(stat, mounted) {
		return slotRecord{}, ErrSlotUnsettled
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxSlotLease+1))
	if err != nil || len(raw) > maxSlotLease {
		return slotRecord{}, ErrSlotUnsettled
	}
	// Read the native Message-compatible JSON without interpreting its fields
	// as current wire input. Only the owned slot fields can authorize cleanup.
	var exact map[string]json.RawMessage
	var record slotRecord
	if strictjson.Decode(raw, &exact, false) != nil || exact == nil || json.Unmarshal(raw, &record) != nil || !slotRequest(record.Message) {
		return slotRecord{}, ErrSlotUnsettled
	}
	// Known ownership fields are exact, including the optional pending marker.
	var identity struct {
		Type    string `json:"type"`
		Format  string `json:"membership_format"`
		Room    string `json:"room_id"`
		Slot    string `json:"slot_id"`
		User    string `json:"ghost_mxid"`
		Call    string `json:"call_id"`
		Pending bool   `json:"slot_create_pending"`
	}
	if strictjson.Decode(raw, &identity, false) != nil || bytes.Equal(bytes.TrimSpace(exact["slot_create_pending"]), []byte("null")) ||
		identity.Type != record.Type || identity.Format != record.MembershipFormat || identity.Call != record.CallID ||
		identity.Room != record.RoomID || identity.Slot != record.SlotID || identity.User != record.GhostMXID || identity.Pending != record.Pending {
		return slotRecord{}, ErrSlotUnsettled
	}
	derived, _, err := slotHash(record.RoomID, record.SlotID)
	if err != nil || derived != name {
		return slotRecord{}, ErrSlotUnsettled
	}
	return record, nil
}

func (j *SlotJournal) write(name string, record slotRecord, fresh bool) error {
	if err := j.check(record.GhostMXID); err != nil {
		return err
	}
	raw, err := json.Marshal(record)
	if err != nil || len(raw) > maxSlotLease {
		return ErrSlotUnsettled
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return err
	}
	temp := "." + name + "." + hex.EncodeToString(nonce[:]) + ".tmp"
	f, err := j.root.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer j.root.Remove(temp)
	if _, err = f.Write(raw); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = j.check(record.GhostMXID); err != nil {
		return err
	}
	if fresh {
		// Rename would replace a concurrent owner's durable intent; linking
		// an exclusive prepared inode will fail instead.
		if err = j.root.Link(temp, name); err != nil {
			return err
		}
	} else {
		current, err := j.read(name)
		if err != nil || !sameSlotOwner(current.Message, record.Message) {
			return ErrSlotUnsettled
		}
		if err = j.root.Rename(temp, name); err != nil {
			return err
		}
	}
	return j.sync()
}

func sameSlotOwner(a, b rtcwire.Message) bool {
	return a.RoomID == b.RoomID && a.SlotID == b.SlotID && a.GhostMXID == b.GhostMXID && a.CallID == b.CallID
}

type observedSlot struct {
	event, author, call string
	open, compatible    bool
}

// readSlots is fresh Matrix state for exact slot ownership, not a roster read.
func readSlots(ctx context.Context, backend SlotBackend, room, slot string) ([]observedSlot, error) {
	raw, err := backend.ReadRoomState(ctx, room)
	if err != nil {
		return nil, err
	}
	if raw == nil || len(raw) > 20000 {
		return nil, ErrSlotUnsettled
	}
	out := make([]observedSlot, 0, 2)
	seen := map[string]bool{}
	for _, blob := range raw {
		var envelope struct {
			Type    string          `json:"type"`
			Key     *string         `json:"state_key"`
			Event   string          `json:"event_id"`
			Sender  string          `json:"sender"`
			Content json.RawMessage `json:"content"`
		}
		if strictjson.Decode(blob, &envelope, false) != nil || envelope.Type == "" {
			return nil, ErrSlotUnsettled
		}
		if envelope.Type != focus.StableRTCSlot && envelope.Type != focus.UnstableRTCSlot {
			continue
		}
		if envelope.Key == nil {
			return nil, ErrSlotUnsettled
		}
		if *envelope.Key != slot {
			continue
		}
		if seen[envelope.Type] || len(envelope.Event) < 2 || !strings.HasPrefix(envelope.Event, "$") || !strings.HasPrefix(envelope.Sender, "@") {
			return nil, ErrSlotUnsettled
		}
		seen[envelope.Type] = true
		var body struct {
			Status      string `json:"status"`
			Call        string `json:"org.mautrix.whatsapp.call_id"`
			Application struct {
				Type string `json:"type"`
			} `json:"application"`
			Encryption struct {
				Type string `json:"type"`
			} `json:"encryption"`
		}
		if len(bytes.TrimSpace(envelope.Content)) == 0 || bytes.TrimSpace(envelope.Content)[0] != '{' || strictjson.Decode(envelope.Content, &body, false) != nil {
			return nil, ErrSlotUnsettled
		}
		out = append(out, observedSlot{event: envelope.Event, author: envelope.Sender, call: body.Call,
			open: body.Status == "open", compatible: body.Application.Type == "m.call" && body.Encryption.Type == "m.per_member"})
	}
	return out, nil
}

// PrepareIncomingSlot only creates a slot after the caller proved both local
// views are live and empty. Existing static encrypted slots are reused and
// never made ours. Any ambiguous write keeps its exclusive journal.
func (j *SlotJournal) PrepareIncomingSlot(ctx context.Context, backend SlotBackend, req rtcwire.Message, stable bool, empty func() bool) (bool, error) {
	if j == nil || ctx == nil || backend == nil || !slotRequest(req) || empty == nil || !empty() {
		return false, ErrSlotUnsettled
	}
	name, stripe, err := slotHash(req.RoomID, req.SlotID)
	if err != nil {
		return false, err
	}
	j.hashes[stripe].Lock()
	defer j.hashes[stripe].Unlock()
	if err = j.check(req.GhostMXID); err != nil {
		return false, err
	}
	if _, err = j.read(name); !errors.Is(err, os.ErrNotExist) {
		return false, ErrSlotUnsettled
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	rows, err := readSlots(ctx, backend, req.RoomID, req.SlotID)
	if err != nil {
		return false, err
	}
	if !empty() || ctx.Err() != nil {
		return false, ErrSlotUnsettled
	}
	reusable := false
	for _, row := range rows {
		if row.open {
			if !row.compatible || row.call != "" {
				return false, ErrSlotOccupied
			}
			reusable = true
		}
	}
	if reusable {
		return false, nil
	}
	rec := slotRecord{Message: req, Pending: true}
	if err = j.write(name, rec, true); err != nil {
		return false, err
	}
	if err = j.check(req.GhostMXID); err != nil {
		return true, err
	}
	if !empty() || ctx.Err() != nil {
		// No network operation was submitted. Remove only the marker
		// just written by this still-live owner.
		existing, readErr := j.read(name)
		if readErr != nil || !sameSlotOwner(existing.Message, req) || !existing.Pending {
			return true, ErrSlotUnsettled
		}
		if removeErr := j.root.Remove(name); removeErr != nil {
			return true, errors.Join(ErrSlotUnsettled, removeErr)
		}
		return false, errors.Join(ErrSlotUnsettled, ctx.Err(), j.sync())
	}
	eventID, err := backend.PutOwnedRTCSlot(ctx, req.RoomID, req.SlotID, req.CallID, stable)
	if err != nil || len(eventID) < 2 || !strings.HasPrefix(eventID, "$") {
		return true, errors.Join(ErrSlotUnsettled, err)
	}
	rec.Pending = false
	return true, j.write(name, rec, false)
}

func (j *SlotJournal) Recover(ctx context.Context, backend SlotBackend, room, slot, verifiedGhost string) error {
	if j == nil || ctx == nil || backend == nil {
		return ErrSlotUnsettled
	}
	name, stripe, err := slotHash(room, slot)
	if err != nil {
		return err
	}
	j.hashes[stripe].Lock()
	defer j.hashes[stripe].Unlock()
	if err = j.check(verifiedGhost); err != nil {
		return err
	}
	record, err := j.read(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || record.GhostMXID != verifiedGhost {
		return ErrSlotUnsettled
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	state, err := readSlots(ctx, backend, room, slot)
	if err != nil {
		return err
	}
	for _, row := range state {
		if row.author != verifiedGhost || row.call != record.CallID {
			continue
		}
		if record.Pending {
			record.Pending = false
			if err = j.write(name, record, false); err != nil {
				return err
			}
		}
		if err = j.check(verifiedGhost); err != nil {
			return err
		}
		digest := sha256.Sum256([]byte("slot-cleanup-v1\x00" + room + "\x00" + row.event))
		if err = backend.RedactOwnedRTCSlot(ctx, room, row.event, hex.EncodeToString(digest[:16])); err != nil {
			return err
		}
	}
	if record.Pending {
		return ErrSlotUnsettled
	}
	if err = j.check(verifiedGhost); err != nil {
		return err
	}
	current, err := j.read(name)
	if err != nil || !sameSlotOwner(current.Message, record.Message) || current.Pending {
		return ErrSlotUnsettled
	}
	if err = j.root.Remove(name); err != nil {
		return err
	}
	return j.sync()
}
