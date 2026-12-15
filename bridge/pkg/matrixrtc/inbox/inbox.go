// Package inbox persists encrypted to-device pages before advancing the
// acknowledgement cursor. A registered handler must durably apply or
// idempotently discard an authenticated event before it reports success.
package inbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto/canonicaljson"
)

var ErrInboxUnsettled = errors.New("encrypted MatrixRTC device inbox is not settled")

const maxJournal = focus.MaxDeviceBody + 64*1024

type Scope struct {
	Homeserver string `json:"homeserver"`
	User       string `json:"user"`
	Device     string `json:"device"`
}
type cursor struct {
	Scope Scope  `json:"scope"`
	Since string `json:"since"`
}
type pending struct {
	Scope   Scope             `json:"scope"`
	From    string            `json:"from"`
	To      string            `json:"to"`
	Applied int               `json:"applied"`
	Events  []json.RawMessage `json:"events"`
}

type Reader interface {
	DeviceIdentity() focus.DeviceInboxIdentity
	ReadDeviceDelta(context.Context, focus.DeviceSyncRequest) (focus.DeviceDelta, error)
}

// Apply is a separately owned, idempotent crypto inbox consumer. The receipt
// is stable across process restarts. Returning nil means safe to acknowledge,
// not that the event was merely received by a channel.
type Apply func(ctx context.Context, receipt string, encrypted json.RawMessage) error

type Inbox struct {
	root                 *os.Root
	scope                Scope
	live                 func() bool
	connection, position string
	mu                   sync.Mutex
}

func Open(directory string, scope Scope, live func() bool) (*Inbox, error) {
	if live == nil || !live() || scope.Homeserver == "" || len(scope.Homeserver) > 1024 || !strings.HasPrefix(scope.User, "@") ||
		len(scope.User) > 512 || scope.Device == "" || scope.Device == "*" || len(scope.Device) > 255 {
		return nil, ErrInboxUnsettled
	}
	if err := os.Mkdir(directory, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	stat, err := os.Lstat(directory)
	if err != nil || !stat.IsDir() || stat.Mode().Perm()&0077 != 0 {
		return nil, ErrInboxUnsettled
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	actual, err := root.Stat(".")
	if err != nil || !os.SameFile(stat, actual) {
		_ = root.Close()
		return nil, ErrInboxUnsettled
	}
	var conn [8]byte
	if _, err = rand.Read(conn[:]); err != nil {
		_ = root.Close()
		return nil, err
	}
	i := &Inbox{root: root, scope: scope, live: live, connection: hex.EncodeToString(conn[:])}
	if err = i.sync(); err != nil {
		_ = root.Close()
		return nil, err
	}
	return i, nil
}

func (i *Inbox) Close() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.root == nil {
		return nil
	}
	err := i.root.Close()
	i.root = nil
	return err
}

func (i *Inbox) check(ctx context.Context) error {
	if i == nil || i.root == nil || !i.live() {
		return ErrInboxUnsettled
	}
	return ctx.Err()
}

func (i *Inbox) sync() error {
	d, err := i.root.Open(".")
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (i *Inbox) read(name string, dst any) error {
	st, err := i.root.Lstat(name)
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > maxJournal {
		return ErrInboxUnsettled
	}
	f, err := i.root.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	open, err := f.Stat()
	if err != nil || !os.SameFile(st, open) {
		return ErrInboxUnsettled
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxJournal+1))
	if err != nil || len(raw) > maxJournal || strictjson.Decode(raw, dst, true) != nil {
		return ErrInboxUnsettled
	}
	return nil
}

func (i *Inbox) write(ctx context.Context, name string, value any) error {
	if err := i.check(ctx); err != nil {
		return err
	}
	raw, err := json.Marshal(value)
	if err != nil || len(raw) > maxJournal {
		return ErrInboxUnsettled
	}
	var suffix [12]byte
	if _, err = rand.Read(suffix[:]); err != nil {
		return err
	}
	temp := "." + hex.EncodeToString(suffix[:]) + ".tmp"
	f, err := i.root.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer i.root.Remove(temp)
	if _, err = f.Write(raw); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = i.check(ctx); err != nil {
		return err
	}
	if err = i.root.Rename(temp, name); err != nil {
		return err
	}
	return i.sync()
}

func numericCursor(x string) (uint64, bool) {
	if x == "" {
		return 0, true
	}
	n, err := strconv.ParseUint(x, 10, 63)
	return n, err == nil && strconv.FormatUint(n, 10) == x
}

func validMovement(p pending) bool {
	from, f := numericCursor(p.From)
	to, t := numericCursor(p.To)
	return f && t && p.To != "" && to >= from && (to != from || len(p.Events) == 0) &&
		p.Events != nil && p.Applied >= 0 && p.Applied <= len(p.Events) && len(p.Events) <= focus.MaxDevicePage
}

func validCiphertext(raw json.RawMessage) bool {
	var outer struct {
		Type    string `json:"type"`
		Sender  string `json:"sender"`
		Content struct {
			Algorithm  string          `json:"algorithm"`
			Ciphertext json.RawMessage `json:"ciphertext"`
		} `json:"content"`
	}
	return len(raw) <= 128*1024 && strictjson.Decode(raw, &outer, false) == nil &&
		outer.Type == "m.room.encrypted" && strings.HasPrefix(outer.Sender, "@") && outer.Content.Algorithm == "m.olm.v1.curve25519-aes-sha2" &&
		bytes.HasPrefix(bytes.TrimSpace(outer.Content.Ciphertext), []byte("{"))
}

func (i *Inbox) removePending(ctx context.Context) error {
	if err := i.check(ctx); err != nil {
		return err
	}
	if err := i.root.Remove("pending.json"); err != nil {
		return err
	}
	return i.sync()
}

func (i *Inbox) commit(ctx context.Context, p pending, apply Apply) error {
	if !validMovement(p) || p.Scope != i.scope {
		return ErrInboxUnsettled
	}
	for _, raw := range p.Events {
		if !validCiphertext(raw) {
			return ErrInboxUnsettled
		}
	}
	for p.Applied < len(p.Events) {
		if err := i.check(ctx); err != nil {
			return err
		}
		raw := p.Events[p.Applied]
		canonical, err := canonicaljson.Marshal(raw)
		if err != nil {
			return ErrInboxUnsettled
		}
		receipt := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s\x00%d\x00%s", p.Scope.Homeserver, p.Scope.User, p.Scope.Device, p.From, p.To, p.Applied, canonical)))
		if err := apply(ctx, hex.EncodeToString(receipt[:]), bytes.Clone(raw)); err != nil {
			return err
		}
		p.Applied++
		if err := i.write(ctx, "pending.json", p); err != nil {
			return err
		}
	}
	if err := i.write(ctx, "cursor.json", cursor{Scope: p.Scope, Since: p.To}); err != nil {
		return err
	}
	return i.removePending(ctx)
}

// Step reads at most one bounded page. A recovered pending page is fully
// reconciled and committed before another server poll can acknowledge it.
func (i *Inbox) Step(ctx context.Context, reader Reader, stable bool, wait time.Duration, apply Apply) error {
	return i.step(ctx, reader, stable, wait, apply, nil)
}

// StepWithDeferral also durably retains route-blocked ciphertext. No
// event in the queue may be used until its original Apply has succeeded.
func (i *Inbox) StepWithDeferral(ctx context.Context, reader Reader, stable bool, wait time.Duration, apply Apply, policy Deferral) error {
	return i.step(ctx, reader, stable, wait, apply, &policy)
}

func (i *Inbox) step(ctx context.Context, reader Reader, stable bool, wait time.Duration, apply Apply, policy *Deferral) error {
	if i == nil || ctx == nil || reader == nil || apply == nil || reader.DeviceIdentity() != (focus.DeviceInboxIdentity{Homeserver: i.scope.Homeserver, User: i.scope.User, Device: i.scope.Device}) {
		return ErrInboxUnsettled
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if err := i.check(ctx); err != nil {
		return err
	}
	base := cursor{Scope: i.scope}
	err := i.read("cursor.json", &base)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if _, ok := numericCursor(base.Since); !ok || base.Scope != i.scope {
		return ErrInboxUnsettled
	}
	var fifo *deferredConsumer
	if policy != nil {
		fifo, err = i.openDeferred(*policy, apply)
		if err != nil {
			return err
		}
		apply = fifo.settle
	}
	var old pending
	found := i.read("pending.json", &old)
	if found == nil {
		if !validMovement(old) || old.Scope != i.scope {
			return ErrInboxUnsettled
		}
		switch {
		case old.To == base.Since && old.Applied == len(old.Events):
			err = i.removePending(ctx)
		case old.From == base.Since:
			err = i.commit(ctx, old, apply)
			base.Since = old.To
		default:
			return ErrInboxUnsettled
		}
		if err != nil || fifo == nil {
			return err
		}
	} else if !errors.Is(found, os.ErrNotExist) {
		return found
	}
	if fifo != nil {
		if err = fifo.replay(ctx); err != nil {
			return err
		}
	}
	delta, err := reader.ReadDeviceDelta(ctx, focus.DeviceSyncRequest{Connection: i.connection, Position: i.position, Since: base.Since, StableSync: stable, Timeout: wait})
	if err != nil {
		// Restart transport position only. The durable to-device cursor never
		// moves in response to an unknown or lost HTTP result.
		i.position = ""
		return err
	}
	if err = i.check(ctx); err != nil {
		return err
	}
	next := pending{Scope: i.scope, From: base.Since, To: delta.Next, Events: delta.Events}
	if !validMovement(next) {
		return ErrInboxUnsettled
	}
	// This encrypted-only journal cannot drop or silently process plaintext
	// events. Account verification/enrollment must own those explicitly.
	for _, raw := range next.Events {
		if !validCiphertext(raw) {
			return ErrInboxUnsettled
		}
	}
	if next.To == next.From {
		i.position = delta.Position
		return nil
	}
	if err = i.write(ctx, "pending.json", next); err != nil {
		return err
	}
	if err = i.commit(ctx, next, apply); err != nil {
		return err
	}
	i.position = delta.Position
	return nil
}
