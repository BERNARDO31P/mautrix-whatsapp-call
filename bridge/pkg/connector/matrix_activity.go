package connector

import (
	"context"
	"time"

	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/event"
)

func (wa *WhatsAppClient) matrixActivityUntil(epoch uint64, now time.Time) time.Time {
	return wa.matrixActivity.Load().until(epoch, now, matrixActivityDuration(wa.Main.Config.MatrixActivitySeconds))
}

func (wa *WhatsAppClient) queueMatrixEventActivity(evt *event.Event) {
	if !wa.matrixPresenceEnabled() || evt == nil || evt.Sender != wa.UserLogin.UserMXID || evt.Timestamp <= 0 {
		return
	}
	wa.queueMatrixActivity(time.UnixMilli(evt.Timestamp))
}

// Called by existing per-login Matrix bridge handlers. No I/O, goroutine or
// timer allocation per event. A burst only extends the existing expiry.
func (wa *WhatsAppClient) queueMatrixActivity(at time.Time) {
	if !wa.matrixPresenceEnabled() || wa.Client == nil || !wa.Client.IsConnected() {
		return
	}
	epoch := wa.presenceEpoch.Load()
	now := time.Now()
	duration := matrixActivityDuration(wa.Main.Config.MatrixActivitySeconds)
	observation := &matrixActivityObservation{epoch: epoch, at: at}
	if observation.until(epoch, now, duration).IsZero() {
		return
	}
	for {
		previous := wa.matrixActivity.Load()
		if !observation.supersedes(previous) || wa.presenceEpoch.Load() != epoch {
			return
		}
		if wa.matrixActivity.CompareAndSwap(previous, observation) {
			if previous.until(epoch, now, duration).IsZero() {
				wa.requestMatrixPresence(false)
			}
			return
		}
	}
}

// Caller holds presenceMu and has checked the linked account privacy policy.
func (wa *WhatsAppClient) announceMatrixActivityLocked(ctx context.Context, force bool, epoch uint64) error {
	if wa.matrixActivityUntil(epoch, time.Now()).IsZero() {
		return nil
	}
	if err := wa.sendPresenceLocked(ctx, types.PresenceAvailable, force, epoch); err != nil {
		return err
	}
	if wa.lastPresenceEpoch == epoch && wa.lastPresence == types.PresenceAvailable {
		wa.matrixActivityAnnounced = true
	}
	return nil
}
