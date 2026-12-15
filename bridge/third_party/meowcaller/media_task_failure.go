package meowcaller

import (
	"context"
	"fmt"
	"io"
)

// failMediaTask propagates a fatal child write error to the media receive loop.
// The first cancellation cause wins, including cancellation by the call owner.
func failMediaTask(cancel context.CancelCauseFunc, task string, err error) {
	if err != nil {
		cancel(fmt.Errorf("%s: %w", task, err))
	}
}

// sendMediaTaskPacket prevents new writes after cancellation and forwards transport
// failures to the owning media session, without changing the first cause.
func sendMediaTaskPacket(ctx context.Context, cancel context.CancelCauseFunc, task string, send func([]byte) (int, error), packet []byte) (int, error) {
	return sendMediaTaskPacketChecked(ctx, cancel, task, send, packet, false)
}

// A generation-bound packet can be dropped only when selection refused the
// write before any I/O. Errors from an attempted write remain fatal.
func sendMediaTaskPacketForGeneration(ctx context.Context, cancel context.CancelCauseFunc, task string, link *relayLink, generation uint64, packet []byte) (int, error) {
	return sendMediaTaskPacketChecked(ctx, cancel, task, func(p []byte) (int, error) {
		return link.sendVideoForGeneration(p, generation)
	}, packet, true)
}

func sendMediaTaskPacketChecked(ctx context.Context, cancel context.CancelCauseFunc, task string, send func([]byte) (int, error), packet []byte, allowSuperseded bool) (int, error) {
	if ctx != nil && ctx.Err() != nil {
		return 0, context.Cause(ctx)
	}
	n, err := send(packet)
	// A refusal before submission does not poison the call. Partial or
	// ambiguous sends remain fatal, even if a writer reports congestion.
	if n == 0 && (err == errRelayMediaCongested || (allowSuperseded && err == errRelayGenerationChanged)) {
		return n, err
	}
	if err == nil && n != len(packet) {
		err = io.ErrShortWrite
	}
	if cancel != nil {
		failMediaTask(cancel, task, err)
	}
	return n, err
}

// The MLow encoder can reject an individual frame. Allow a small number of
// consecutive failures, but never keep a connected call silently dropping audio.
const maxConsecutiveMlowEncodeFailures = 3

type audioEncodeFailures struct {
	consecutive int
}

// observe is owned by the audio sender goroutine. A successful encode resets
// the consecutive failure budget. Opus retains its immediate-failure behavior.
func (f *audioEncodeFailures) observe(cancel context.CancelCauseFunc, task string, limit int, err error) bool {
	if err == nil {
		f.consecutive = 0
		return false
	}
	f.consecutive++
	if f.consecutive >= limit {
		failMediaTask(cancel, task, err)
		return true
	}
	return false
}
