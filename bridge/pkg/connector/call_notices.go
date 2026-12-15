package connector

import (
	"context"
	"sync"
	"time"
)

const (
	callNoticeQueueDepth   = 16
	callNoticeLookupBudget = 2 * time.Second
)

type callNoticeWork struct {
	ctx context.Context
	run func(context.Context)
}

// callNoticeQueue keeps optional Matrix portal work off the WhatsApp event
// dispatcher. Exactly one job may be in the SDK at a time, including across
// a reconnect: QueueRemoteEvent does not accept a per-request context.
type callNoticeQueue struct {
	mu              sync.Mutex
	pending         []callNoticeWork
	running, paused bool
	connection      context.Context
	cancel          context.CancelFunc
}

func (q *callNoticeQueue) enqueue(ctx context.Context, run func(context.Context)) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.paused || ctx.Err() != nil || len(q.pending) >= callNoticeQueueDepth {
		return false
	}
	if q.connection == nil {
		q.connection, q.cancel = context.WithCancel(ctx)
	}
	q.pending = append(q.pending, callNoticeWork{q.connection, run})
	if !q.running {
		q.running = true
		go q.process()
	}
	return true
}

func (q *callNoticeQueue) pause() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.paused = true
	q.pending = nil
	if q.cancel != nil {
		q.cancel()
		q.cancel = nil
		q.connection = nil
	}
}

func (q *callNoticeQueue) resume() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.paused = false
}

func (q *callNoticeQueue) process() {
	for {
		q.mu.Lock()
		if len(q.pending) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		work := q.pending[0]
		q.pending[0] = callNoticeWork{}
		q.pending = q.pending[1:]
		q.mu.Unlock()
		if work.ctx.Err() != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(work.ctx, callNoticeLookupBudget)
		work.run(ctx)
		cancel()
	}
}
