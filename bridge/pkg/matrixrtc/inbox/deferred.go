package inbox

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"maunium.net/go/mautrix/crypto/canonicaljson"
)

const (
	deferredName     = "deferred-ciphertext.json"
	maxDeferred      = 128
	maxReplayPerStep = 4
)

type deferredEvent struct {
	Receipt string          `json:"receipt"`
	Raw     json.RawMessage `json:"event"`
}

type deferredDocument struct {
	Scope Scope           `json:"scope"`
	Queue []deferredEvent `json:"queue"`
}

// Deferral checks which apply errors prove no cryptographic state was committed
// and an exact call authorization may become available. Candidate is only a
// scheduling hint: Apply must still perform every sender and route check.
type Deferral struct {
	WaitForRoute func(error) bool
	Candidate    func(user, senderKey string) bool
}

type senderLane struct {
	User string
	Key  string
}

func laneFor(raw json.RawMessage) (senderLane, bool) {
	var envelope struct {
		Sender  string `json:"sender"`
		Content struct {
			SenderKey string `json:"sender_key"`
		} `json:"content"`
	}
	if !validCiphertext(raw) || strictjson.Decode(raw, &envelope, false) != nil ||
		len(envelope.Sender) > 512 || len(envelope.Content.SenderKey) != 43 {
		return senderLane{}, false
	}
	key, err := base64.RawStdEncoding.Strict().DecodeString(envelope.Content.SenderKey)
	if err != nil || len(key) != 32 {
		return senderLane{}, false
	}
	return senderLane{envelope.Sender, envelope.Content.SenderKey}, true
}

type deferredConsumer struct {
	inbox  *Inbox
	policy Deferral
	apply  Apply
	doc    deferredDocument
}

func (i *Inbox) openDeferred(p Deferral, apply Apply) (*deferredConsumer, error) {
	if p.WaitForRoute == nil || p.Candidate == nil || apply == nil {
		return nil, ErrInboxUnsettled
	}
	d := &deferredConsumer{inbox: i, policy: p, apply: apply, doc: deferredDocument{Scope: i.scope}}
	if err := i.read(deferredName, &d.doc); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if d.doc.Scope != i.scope || len(d.doc.Queue) > maxDeferred {
		return nil, ErrInboxUnsettled
	}
	seen := make(map[string]bool, len(d.doc.Queue))
	for _, row := range d.doc.Queue {
		_, ok := laneFor(row.Raw)
		key, err := hex.DecodeString(row.Receipt)
		if !ok || err != nil || len(key) != 32 || strings.ToLower(row.Receipt) != row.Receipt || seen[row.Receipt] {
			return nil, ErrInboxUnsettled
		}
		seen[row.Receipt] = true
	}
	return d, nil
}

// settle applies an event or fsyncs its original ciphertext into the private
// queue before the outer inbox advances its index. A crash between those writes
// reuses the same delivery receipt, not a second queue entry.
func (d *deferredConsumer) settle(ctx context.Context, receipt string, raw json.RawMessage) error {
	lane, ok := laneFor(raw)
	if !ok {
		return d.apply(ctx, receipt, raw)
	}
	var ordered bool
	for _, row := range d.doc.Queue {
		if row.Receipt == receipt {
			old, oldErr := canonicaljson.Marshal(row.Raw)
			next, nextErr := canonicaljson.Marshal(raw)
			if oldErr != nil || nextErr != nil || !bytes.Equal(old, next) {
				return ErrInboxUnsettled
			}
			return nil
		}
		prev, _ := laneFor(row.Raw)
		ordered = ordered || prev == lane
	}
	if !ordered {
		if err := d.apply(ctx, receipt, raw); err == nil || !d.policy.WaitForRoute(err) {
			return err
		}
	}
	if len(d.doc.Queue) >= maxDeferred {
		return ErrInboxUnsettled
	}
	d.doc.Queue = append(d.doc.Queue, deferredEvent{receipt, bytes.Clone(raw)})
	return d.inbox.write(ctx, deferredName, d.doc)
}

func (d *deferredConsumer) replay(ctx context.Context) error {
	blocked := make(map[senderLane]bool)
	kept := make([]deferredEvent, 0, len(d.doc.Queue))
	var n int
	for _, row := range d.doc.Queue {
		lane, _ := laneFor(row.Raw)
		if n >= maxReplayPerStep || blocked[lane] || !d.policy.Candidate(lane.User, lane.Key) {
			kept = append(kept, row)
			blocked[lane] = true
			continue
		}
		n++
		if err := d.apply(ctx, row.Receipt, row.Raw); err != nil {
			if !d.policy.WaitForRoute(err) {
				return err
			}
			kept = append(kept, row)
			blocked[lane] = true
		}
	}
	if len(kept) == len(d.doc.Queue) {
		return nil
	}
	d.doc.Queue = kept
	return d.inbox.write(ctx, deferredName, d.doc)
}
