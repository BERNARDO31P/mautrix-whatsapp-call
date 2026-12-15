package leave

import (
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

const stateType = "org.matrix.msc3401.call.member"

type StateEvent struct {
	Type, StateKey, Sender, EventID string
	Content                         json.RawMessage
	Unsigned                        json.RawMessage
}

type snapshot struct {
	active               bool
	emittedDelay         string
	createdMS, expiresMS uint64
}

func readOwnedState(o Owner, events []StateEvent) (snapshot, error) {
	var result snapshot
	seen := false
	if !o.valid() || len(events) > 20000 {
		return result, ErrUnsettled
	}
	for _, event := range events {
		if event.Type == "" {
			return snapshot{}, ErrUnsettled
		}
		if event.Type != stateType || event.StateKey != o.StateKey() {
			continue
		}
		if seen || event.Sender != o.User || len(event.Content) > 256*1024 || len(event.Unsigned) > 256*1024 {
			return snapshot{}, ErrUnsettled
		}
		seen = true
		var fields map[string]json.RawMessage
		if strictjson.Decode(event.Content, &fields, false) != nil || fields == nil {
			return snapshot{}, ErrUnsettled
		}
		if len(fields) > 0 {
			var device, member string
			if json.Unmarshal(fields["device_id"], &device) != nil || json.Unmarshal(fields["membershipID"], &member) != nil || device != o.Device || member != o.Member {
				return snapshot{}, ErrUnsettled
			}
			result.active = true
			// Old persisted states need not carry these fields. They may be
			// cleaned normally but cannot settle an ambiguous specific publication.
			_ = json.Unmarshal(fields["created_ts"], &result.createdMS)
			_ = json.Unmarshal(fields["expires"], &result.expiresMS)
			continue
		}
		if event.EventID == "" || len(event.Unsigned) == 0 {
			continue
		}
		var unsigned map[string]json.RawMessage
		if strictjson.Decode(event.Unsigned, &unsigned, false) != nil || unsigned == nil {
			return snapshot{}, ErrUnsettled
		}
		var stable, unstable string
		if raw, has := unsigned["delay_id"]; has {
			if json.Unmarshal(raw, &stable) != nil || !validDelayID(stable) {
				return snapshot{}, ErrUnsettled
			}
		}
		if raw, has := unsigned["org.matrix.msc4140.delay_id"]; has {
			if json.Unmarshal(raw, &unstable) != nil || !validDelayID(unstable) {
				return snapshot{}, ErrUnsettled
			}
		}
		if stable != "" && unstable != "" && stable != unstable {
			return snapshot{}, ErrUnsettled
		}
		if stable == "" {
			stable = unstable
		}
		result.emittedDelay = stable
	}
	return result, nil
}

type Backend interface {
	// ReadAuthoritative must fetch current room state from the configured
	// homeserver. A cache, or a result from another room, is not proof.
	ReadAuthoritative(context.Context, string) ([]StateEvent, error)
	ArmLegacyLeave(context.Context, string, string, time.Duration) (string, error)
	CancelLegacyLeave(context.Context, string) error
	WithdrawLegacyMembership(context.Context, string, string) error
}

// ArmOnce records the non-idempotent intent before the HTTP request.
// A missing or lost response stays unknown and forbids another creation.
func ArmOnce(ctx context.Context, j *Journal, backend Backend, o Owner, timeout time.Duration) (string, error) {
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if timeout.Milliseconds() < 1 {
		return "", ErrUnsettled
	}
	op, err := j.begin(o)
	if err != nil {
		return "", err
	}
	id, err := backend.ArmLegacyLeave(ctx, o.Room, o.StateKey(), timeout)
	if err != nil {
		return "", errors.Join(ErrUnsettled, err)
	}
	if err := j.identify(op, id); err != nil {
		return "", errors.Join(ErrUnsettled, err)
	}
	return id, nil
}

// Recover reconciles exact recorded delay IDs only while the identity and
// room/slot exclusion are held. A homeserver 404 cannot settle a delay by
// itself: cancellation, or the exact published tombstone, is needed.
func Recover(ctx context.Context, j *Journal, backend Backend, o Owner) error {
	return recover(ctx, j, backend, o, 5*time.Second, 250*time.Millisecond)
}

func recover(ctx context.Context, j *Journal, backend Backend, o Owner, budget, interval time.Duration) error {
	read := func(ctx context.Context) (snapshot, error) {
		if ctx.Err() != nil {
			return snapshot{}, ctx.Err()
		}
		list, err := backend.ReadAuthoritative(ctx, o.Room)
		if err != nil {
			return snapshot{}, err
		}
		if ctx.Err() != nil {
			return snapshot{}, ctx.Err()
		}
		return readOwnedState(o, list)
	}
	operations, err := j.identified(o)
	if err != nil {
		return err
	}
	initial, err := read(ctx)
	if err != nil {
		return err
	}
	publication, err := j.pendingPublication(o)
	if err == nil {
		if !initial.active || initial.createdMS != publication.CreatedMS || initial.expiresMS != publication.ExpiresMS {
			return ErrUnsettled
		}
		if err = j.settlePublication(publication); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, record := range operations {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := backend.CancelLegacyLeave(ctx, *record.DelayID); err != nil {
			if !errors.Is(err, focus.ErrDelayMissing) {
				return err
			}
			sub, cancel := context.WithTimeout(ctx, budget)
			err = confirmedAfterMissing(sub, *record.DelayID, interval, read)
			cancel()
			if err != nil {
				return err
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := j.settle(record); err != nil {
			return err
		}
	}
	state, err := read(ctx)
	if err != nil {
		return err
	}
	if state.active {
		if err := backend.WithdrawLegacyMembership(ctx, o.Room, o.StateKey()); err != nil {
			return err
		}
	}
	state, err = read(ctx)
	if err != nil {
		return err
	}
	if state.active {
		return ErrUnsettled
	}
	return j.clearOwned(o)
}

func confirmedAfterMissing(ctx context.Context, id string, interval time.Duration, read func(context.Context) (snapshot, error)) error {
	for {
		state, err := read(ctx)
		if err != nil {
			return errors.Join(ErrUnsettled, err)
		}
		if !state.active && state.emittedDelay == id {
			return nil
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(ErrUnsettled, ctx.Err())
		case <-timer.C:
		}
	}
}
