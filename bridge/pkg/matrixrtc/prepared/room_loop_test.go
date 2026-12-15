package prepared

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"maunium.net/go/mautrix/id"
)

type readRoomDelta func(context.Context, focus.RoomSyncRequest) (focus.RoomDelta, error)

func (r readRoomDelta) ReadRoomDelta(ctx context.Context, req focus.RoomSyncRequest) (focus.RoomDelta, error) {
	return r(ctx, req)
}

func TestRoomLoopIssuesOnlyCommittedPositionsAndBurnsEpochAfterGap(t *testing.T) {
	own := id.UserID("@owned:example.invalid")
	now := time.Now()
	first, _ := roomDeltaFixture(t, now, own)
	first.StickySectionPresent = true
	feed, err := NewDeltaFeed(fixtureRoom, own, 11)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var conn string
	calls := 0
	reader := readRoomDelta(func(ctx context.Context, req focus.RoomSyncRequest) (focus.RoomDelta, error) {
		calls++
		if req.Room != string(fixtureRoom) || !req.StableSync || len(req.Connection) != 16 {
			t.Fatalf("incorrect sync scope: %+v", req)
		}
		if calls == 1 {
			conn = req.Connection
			if req.Position != "" || req.Timeout != 0 {
				t.Fatalf("unexpected starting cursor or timeout: %+v", req)
			}
			return first, nil
		}
		view, viewErr := feed.Snapshot(time.Now(), true)
		if viewErr != nil || !view.RoomJoined || !view.StickyLive ||
			calls != 2 || conn != req.Connection || req.Position != first.Position || req.Timeout <= 0 {
			t.Fatalf("did not continue from a committed room update: %+v, %v", req, viewErr)
		}
		return focus.RoomDelta{RoomPresent: true, Position: "p1", Limited: true}, nil
	})
	if err := feed.Run(ctx, reader, fixtureLease(true), true); !errors.Is(err, ErrRoomViewUnavailable) {
		t.Fatalf("limited room delta did not revoke sync generation: %v", err)
	}
	if view, err := feed.Snapshot(time.Now(), true); !view.Interrupted || !errors.Is(err, ErrRoomViewUnavailable) {
		t.Fatalf("revoked sync generation still produces a room view: %v", err)
	}
	if err := feed.Run(ctx, reader, fixtureLease(true), true); !errors.Is(err, ErrRoomViewUnavailable) || calls != 2 {
		t.Fatal("same sync generation restarted")
	}
}

func TestRoomLoopRejectsResponseAfterCancellation(t *testing.T) {
	own := id.UserID("@owned:example.invalid")
	first, _ := roomDeltaFixture(t, time.Now(), own)
	first.StickySectionPresent = true
	feed, err := NewDeltaFeed(fixtureRoom, own, 12)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader := readRoomDelta(func(context.Context, focus.RoomSyncRequest) (focus.RoomDelta, error) {
		cancel()
		return first, nil
	})
	if err := feed.Run(ctx, reader, fixtureLease(true), false); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation dropped or swallowed: %v", err)
	}
	view, err := feed.Snapshot(time.Now(), true)
	if !view.Interrupted || view.RoomJoined || !errors.Is(err, ErrRoomViewUnavailable) {
		t.Fatal("cancelled response was used after its generation ended")
	}
}

func TestGovernedRoomLoopCannotSkipAlreadyDeliveredRevision(t *testing.T) {
	own := id.UserID("@owned:example.invalid")
	first, _ := roomDeltaFixture(t, time.Now(), own)
	first.StickySectionPresent = true
	f, e := NewDeltaFeed(fixtureRoom, own, 95)
	if e != nil {
		t.Fatal(e)
	}
	reject := errors.New("fatal topology change")
	var request, reduced uint64
	reader := readRoomDelta(func(_ context.Context, req focus.RoomSyncRequest) (focus.RoomDelta, error) {
		request++
		if request != reduced+1 {
			t.Fatal("issued another request before applying governing proof")
		}
		if request == 1 {
			return first, nil
		}
		if request == 2 {
			return focus.RoomDelta{Position: "next", RoomPresent: true}, nil
		}
		t.Fatal("failed revision did not stop sync")
		return focus.RoomDelta{}, nil
	})
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	e = f.run(ctx, reader, fixtureLease(true), true, func(context.Context) error {
		s, err := f.Snapshot(time.Now(), true)
		if err != nil {
			t.Fatal(err)
		}
		reduced++
		if s.Revision != reduced {
			t.Fatal("coalesced independently delivered revisions")
		}
		if reduced == 2 {
			return reject
		}
		return nil
	})
	if !errors.Is(e, reject) || reduced != 2 || request != 2 {
		t.Fatal(e)
	}
	if s, e := f.Snapshot(time.Now(), true); !s.Interrupted || !errors.Is(e, ErrRoomViewUnavailable) {
		t.Fatal("could revive failed feed", e)
	}
}
