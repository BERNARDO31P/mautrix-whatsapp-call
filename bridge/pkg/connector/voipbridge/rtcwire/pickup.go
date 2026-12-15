package rtcwire

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// StreamFrames preserves the last successfully read frame before EOF. Closing
// the result channel signals failure without cancelling the consumer ahead of
// any queued terminal decision. The caller must interrupt a blocked read when
// ctx ends (the gateway closes its socket).
func StreamFrames(ctx context.Context, read func() (Message, error)) <-chan Message {
	frames := make(chan Message, 1)
	go func() {
		defer close(frames)
		for ctx.Err() == nil {
			msg, err := read()
			if err != nil {
				return
			}
			select {
			case frames <- msg:
			case <-ctx.Done():
				return
			}
		}
	}()
	return frames
}

// PickupBuffer holds only ordered, bounded controls received after Matrix
// answers but before the provider accepts. Real-time media has no value until
// acceptance, and retaining it would back up the private socket writer.
type PickupBuffer struct {
	Controls           []Message
	DroppedVideo       bool
	ParticipantRequest *Message

	allowParticipantRequest bool
}

// MaxPickupControls bounds controls held before the provider confirms pickup.
const MaxPickupControls = 32

// ErrPickupRejected is only a typed Matrix decline, not a transport failure,
// EOF, a generic hangup or an inferred decision from a timeout.
var ErrPickupRejected = errors.New("Matrix participant rejected the call during WhatsApp pickup")

// AwaitPickup drains worker frames while the provider pickup is pending. The
// caller owns the outer call lifetime and must terminate the exact call on
// error, including an ambiguous provider submission. The buffered completion
// channel lets a canceled provider return without retaining the reader.
func AwaitPickup(ctx context.Context, callID string, frames <-chan Message, allowParticipantRequest bool, answer func(context.Context) error) (PickupBuffer, error) {
	pending := PickupBuffer{allowParticipantRequest: allowParticipantRequest}
	// Don't submit an answer when Matrix has already ended the call in a
	// readable frame. This preflight does not wait for work still on the wire.
	if err := pending.readReady(ctx, callID, frames); err != nil {
		return PickupBuffer{}, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		if err := ctx.Err(); err != nil {
			done <- err
			return
		}
		done <- answer(ctx)
	}()
	return pending.awaitResult(ctx, callID, frames, done)
}

func (p *PickupBuffer) consume(callID string, msg Message, ok bool) error {
	if !ok {
		return io.EOF
	}
	if msg.CallID != callID {
		return fmt.Errorf("call ID mismatch during RTC pickup")
	}
	switch msg.Type {
	case "matrix_audio":
	case "matrix_video":
		p.DroppedVideo = true
	case "matrix_participant_request":
		// The worker's bounded setup timer can reach this request before
		// provider pickup settles. Keep exactly one, but do not negotiate
		// or snapshot a roster until the group gateway is admitted.
		if !p.allowParticipantRequest || p.ParticipantRequest != nil || !IsParticipantRequest(msg, callID) {
			return fmt.Errorf("invalid or repeated participant request during RTC pickup")
		}
		p.ParticipantRequest = &msg
	case "matrix_video_resync", "matrix_video_start", "matrix_video_screen_start", "matrix_video_stop", "matrix_video_mute", "matrix_video_unmute", "matrix_audio_mute", "matrix_audio_unmute":
		if len(p.Controls) >= MaxPickupControls {
			return fmt.Errorf("RTC pickup control queue full")
		}
		p.Controls = append(p.Controls, msg)
	case "reject":
		return ErrPickupRejected
	case "hangup":
		return fmt.Errorf("Matrix participant ended the call during WhatsApp pickup")
	case "error":
		return fmt.Errorf("RTC worker: %s", msg.Reason)
	default:
		return fmt.Errorf("unexpected RTC worker event %q during pickup", msg.Type)
	}
	return nil
}

func (p *PickupBuffer) readReady(ctx context.Context, callID string, frames <-chan Message) error {
	// Inspect the visible FIFO and one additional readable item (including
	// closure). Do not chase a continuous stream or wait for future frames.
	for remaining := len(frames) + 1; remaining > 0; remaining-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case msg, ok := <-frames:
			if err := p.consume(callID, msg, ok); err != nil {
				return err
			}
		default:
			return ctx.Err()
		}
	}
	return ctx.Err()
}

func (p *PickupBuffer) awaitResult(ctx context.Context, callID string, frames <-chan Message, done <-chan error) (PickupBuffer, error) {
	for {
		if err := ctx.Err(); err != nil {
			return PickupBuffer{}, err
		}
		select {
		case <-ctx.Done():
			return PickupBuffer{}, ctx.Err()
		case err := <-done:
			if err != nil {
				return PickupBuffer{}, err
			}
			// A provider response must not outrun an already-readable terminal.
			if err := p.readReady(ctx, callID, frames); err != nil {
				return PickupBuffer{}, err
			}
			return *p, nil
		case msg, ok := <-frames:
			if err := p.consume(callID, msg, ok); err != nil {
				return PickupBuffer{}, err
			}
		}
	}
}
