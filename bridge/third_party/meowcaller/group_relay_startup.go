package meowcaller

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// A superseded snapshot can be retried only before submitting on the active
// channel, or after abandoning an uninstalled replacement channel.
var errGroupRelaySnapshotSuperseded = errors.New("meowcaller: group relay snapshot superseded")

const groupRelayStartupMaxAttempts = 4

// A successful submission may have committed an older snapshot while the
// roster advanced. Reconcile that newer snapshot without repeating a failed
// or ambiguous send. The attempt owns all snapshot and channel operations.
func reconcileInitialGroupAllocation(ctx context.Context, attempt func() (bool, error)) error {
	for i := 0; i < groupRelayStartupMaxAttempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		settled, err := attempt()
		if err != nil && !errors.Is(err, errGroupRelaySnapshotSuperseded) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && settled {
			return nil
		}
	}
	return fmt.Errorf("meowcaller: group relay snapshot changed during %d startup attempts", groupRelayStartupMaxAttempts)
}

// A failed write to the currently installed channel has an uncertain delivery
// outcome. Unlike an abandoned migration candidate, it cannot safely be
// followed by a keepalive for the previously committed allocation.
var errGroupRelayActiveSubmission = errors.New("meowcaller: active group relay allocation submission failed")

func submitActiveGroupRelayAllocation(send func([]byte) (int, error), packet []byte) error {
	n, err := send(packet)
	if err == nil && n != len(packet) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return fmt.Errorf("%w: %w", errGroupRelayActiveSubmission, err)
	}
	return nil
}
