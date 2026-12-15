package meowcaller

import "context"

// mediaKeyframeRequests decouples protocol tasks from application callbacks.
// At most one request waits behind the callback currently executing. A new
// keyframe satisfies repeated requests; they do not require distinct frames.
// The worker is deliberately not joined during shutdown: a caller-provided
// callback may block indefinitely. Cancellation discards queued requests but
// cannot interrupt a callback that has already begun.
type mediaKeyframeRequests struct {
	pending chan struct{}
}

func newMediaKeyframeRequests() *mediaKeyframeRequests {
	return &mediaKeyframeRequests{pending: make(chan struct{}, 1)}
}

func (r *mediaKeyframeRequests) request(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	select {
	case r.pending <- struct{}{}:
	default:
	}
}

func (r *mediaKeyframeRequests) run(ctx context.Context, callback func()) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.pending:
			if ctx.Err() != nil {
				return
			}
			callback()
		}
	}
}
