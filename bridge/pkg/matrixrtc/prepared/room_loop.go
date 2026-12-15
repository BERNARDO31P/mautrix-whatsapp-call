package prepared

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"slices"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

// RoomDeltaReader reads only the call room. The worker must supply the
// authorization already bound to its verified Matrix device.
type RoomDeltaReader interface {
	ReadRoomDelta(context.Context, focus.RoomSyncRequest) (focus.RoomDelta, error)
}

// Run reads one uninterrupted, single-room sync generation. It burns the
// generation on return, including cancellation or a server gap. A supervisor
// may start a new generation; it must not reuse the old admission witness.
func (f *DeltaFeed) Run(ctx context.Context, reader RoomDeltaReader, lease Lease, stable bool) error {
	return f.run(ctx, reader, lease, stable, nil)
}

// run invokes the scoped admission reducer on every applied revision before
// polling again. Sampling periodically could miss a transient membership.
func (f *DeltaFeed) run(ctx context.Context, reader RoomDeltaReader, lease Lease, stable bool, consume func(context.Context) error) error {
	if ctx == nil || f == nil || reader == nil || lease == nil || !lease.Live() {
		return ErrRoomViewUnavailable
	}
	f.mu.Lock()
	if f.running || f.dead || f.revision != 0 {
		f.mu.Unlock()
		return ErrRoomViewUnavailable
	}
	f.running = true
	f.mu.Unlock()
	defer f.Interrupt()

	var conn [8]byte
	if _, err := rand.Read(conn[:]); err != nil {
		return err
	}
	req := focus.RoomSyncRequest{Connection: hex.EncodeToString(conn[:]), Room: string(f.room), StableSync: stable, MemberUsers: slices.Clone(f.memberUsers)}
	for lease.Live() {
		if err := ctx.Err(); err != nil {
			return err
		}
		started := time.Now()
		poll, cancel := context.WithTimeout(ctx, 10*time.Second)
		issue := req
		issue.MemberUsers = slices.Clone(req.MemberUsers)
		delta, err := reader.ReadRoomDelta(poll, issue)
		cancel()
		if err != nil {
			return errors.Join(ErrRoomViewUnavailable, err)
		}
		if !lease.Live() || ctx.Err() != nil {
			return errors.Join(ErrRoomViewUnavailable, ctx.Err())
		}
		if err := f.Apply(req.Position, delta, time.Now()); err != nil {
			return err
		}
		if consume != nil {
			if err := consume(ctx); err != nil {
				return err
			}
		}
		req.Position = delta.Position
		req.Timeout = 6 * time.Second
		// A proxy or a busy room may respond without long polling. Bound
		// the request rate without delaying an already delivered update.
		if remaining := 100*time.Millisecond - time.Since(started); remaining > 0 {
			timer := time.NewTimer(remaining)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return ErrRoomViewUnavailable
}
