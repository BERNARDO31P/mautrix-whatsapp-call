package connector

import (
	"context"
	"errors"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
	bridgev2matrix "maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
)

const matrixPresenceInterval = 30 * time.Second
const matrixPresenceTimeout = 10 * time.Second
const matrixPrivacyRefreshInterval = 10 * time.Minute
const matrixNativePresenceMaxAge = 3 * matrixPresenceInterval

func (wa *WhatsAppClient) matrixPresenceEnabled() bool {
	return wa.Main != nil && wa.Main.Bridge != nil && wa.UserLogin != nil &&
		matrixPresenceOwnerAllowed(wa.Main.Config.MatrixPresenceUser, wa.Main.Config.MatrixPresenceUsers, wa.UserLogin.UserMXID.String(), wa.Main.Bridge.Background)
}

func (wa *WhatsAppClient) resetPresenceCache() {
	wa.presenceEpoch.Add(1)
}

// Preserve the initial presence/pushname announcement on connection and app
// state updates. When opted in, do not overwrite a real Matrix online state
// with the old unconditional unavailable announcement.
func (wa *WhatsAppClient) refreshOwnPresence(ctx context.Context) error {
	if !wa.matrixPresenceEnabled() {
		return wa.updatePresence(ctx, types.PresenceUnavailable)
	}
	wa.requestMatrixPresence(true)
	return nil
}

// Event delivery is an optional fast path; the periodic read also covers
// servers which do not forward presence EDUs to application services.
func (wa *WhatsAppConnector) initMatrixPresenceEvents() {
	mx, ok := wa.Bridge.Matrix.(*bridgev2matrix.Connector)
	if !ok || mx.EventProcessor == nil {
		return
	}
	mx.EventProcessor.On(event.EphemeralEventPresence, wa.handleMatrixOwnerPresence)
}

func (wa *WhatsAppConnector) handleMatrixOwnerPresence(ctx context.Context, evt *event.Event) {
	if evt == nil || evt.RoomID != "" || !matrixPresenceOwnerAllowed(wa.Config.MatrixPresenceUser, wa.Config.MatrixPresenceUsers, evt.Sender.String(), wa.Bridge.Background) {
		return
	}
	user, err := wa.Bridge.GetExistingUserByMXID(ctx, evt.Sender)
	if err != nil || user == nil {
		return
	}
	for _, login := range user.GetUserLogins() {
		if client, ok := login.Client.(*WhatsAppClient); ok && client.Main == wa && client.matrixPresenceEnabled() {
			client.requestMatrixPresence(false)
		}
	}
}

func (wa *WhatsAppClient) requestMatrixPresence(force bool) {
	if force {
		wa.matrixPresenceForce.Store(true)
	}
	select {
	case wa.matrixPresenceWake <- struct{}{}:
	default:
	}
}

func (wa *WhatsAppClient) matrixPresenceLoop(ctx context.Context) {
	ticker := time.NewTicker(matrixPresenceInterval)
	defer ticker.Stop()
	expiry := time.NewTimer(time.Hour)
	defer expiry.Stop()
	expiry.Stop()
	var expiryC <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-expiryC:
		case <-wa.matrixPresenceWake:
		}
		refreshSucceeded := false
		if wa.Client != nil && wa.Client.IsConnected() {
			if wa.matrixPresenceEnabled() {
				err := wa.syncOwnMatrixPresence(ctx, wa.matrixPresenceForce.Swap(false))
				refreshSucceeded = err == nil
				if err != nil && ctx.Err() == nil {
					zerolog.Ctx(ctx).Debug().Err(err).Msg("Matrix owner presence refresh failed")
				}
			} else {
				wa.flushLegacyPresence(ctx)
				wa.checkLegacyPresencePrivacy(ctx)
			}
		}
		if !expiry.Stop() {
			select {
			case <-expiry.C:
			default:
			}
		}
		expiryC = nil
		if wa.matrixPresenceEnabled() {
			epoch := wa.presenceEpoch.Load()
			if until := wa.matrixActivityUntil(epoch, time.Now()); !until.IsZero() {
				expiry.Reset(time.Until(until))
				expiryC = expiry.C
			} else if refreshSucceeded {
				// Activity may have expired while a presence write was in flight.
				// Reconcile immediately instead of waiting for the periodic poll.
				// Failed requests retain the normal bounded retry cadence.
				wa.presenceMu.Lock()
				needsExpiry := wa.matrixActivityAnnounced && wa.lastPresenceEpoch == epoch
				wa.presenceMu.Unlock()
				if needsExpiry {
					expiry.Reset(0)
					expiryC = expiry.C
				}
			}
		}
	}
}

// Typing and chat-view handlers must not wait on a WhatsApp privacy IQ or
// Matrix presence read. Keep only the latest request, scoped to this connection.
func (wa *WhatsAppClient) queueLegacyPresence(available bool) {
	wa.legacyPresencePending.Store(&legacyPresenceRequest{
		available: available,
		epoch:     wa.presenceEpoch.Load(),
		created:   time.Now(),
	})
	wa.requestMatrixPresence(false)
}

func (wa *WhatsAppClient) flushLegacyPresence(ctx context.Context) {
	request := wa.legacyPresencePending.Swap(nil)
	if request == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, matrixPresenceTimeout)
	defer cancel()
	wa.presenceMu.Lock()
	defer wa.presenceMu.Unlock()
	if ctx.Err() != nil || !request.current(wa.presenceEpoch.Load(), time.Now()) || wa.legacyPresencePending.Load() != nil {
		return
	}
	presence := types.PresenceUnavailable
	if request.available {
		presence = types.PresenceAvailable
	}
	if err := wa.sendPresenceGuardedLocked(ctx, presence, false, request.epoch, request); err != nil && ctx.Err() == nil {
		zerolog.Ctx(ctx).Debug().Err(err).Msg("Legacy presence update failed")
	}
}

// Use the existing owner's double puppet, not an administrator token or
// another user's ghost. Reading presence does not initiate a Matrix sync or
// change the owner's Matrix presence. Never query another user's presence.
func (wa *WhatsAppClient) syncOwnMatrixPresence(ctx context.Context, force bool) error {
	if !wa.matrixPresenceEnabled() {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, matrixPresenceTimeout)
	defer cancel()
	wa.presenceMu.Lock()
	defer wa.presenceMu.Unlock()
	if ctx.Err() != nil || wa.Client == nil || !wa.Client.IsConnected() {
		return nil
	}
	epoch := wa.presenceEpoch.Load()
	if wa.lastPresenceEpoch != epoch {
		wa.matrixActivityAnnounced = false
		wa.matrixNativePresenceConfirmed = time.Time{}
	}
	// Privacy belongs to this WhatsApp login, not the homeserver operator.
	// A forced refresh also covers reconnects, where cached settings can be stale.
	allowed, err := wa.ownPresenceAllowedLocked(ctx, force)
	if ctx.Err() != nil || wa.presenceEpoch.Load() != epoch {
		return ctx.Err()
	}
	if !allowed {
		wa.matrixActivityAnnounced = false
		wa.matrixNativePresenceConfirmed = time.Time{}
		// Withdraw a previously announced online state. Otherwise do not
		// disclose the owner's current Matrix activity at all. Preserve the
		// existing initial unavailable announcement for push-name handling.
		if force || (wa.lastPresenceEpoch == epoch && wa.lastPresence == types.PresenceAvailable) {
			if sendErr := wa.sendPresenceLocked(ctx, types.PresenceUnavailable, false, epoch); sendErr != nil {
				return sendErr
			}
		}
		return err
	}
	// Recent explicit activity is sufficient without a homeserver presence read.
	if !wa.matrixActivityUntil(epoch, time.Now()).IsZero() {
		return wa.announceMatrixActivityLocked(ctx, force, epoch)
	}
	owner := wa.UserLogin.UserMXID
	lookupCtx, cancelLookup := context.WithTimeout(ctx, 4*time.Second)
	defer cancelLookup()
	user, err := wa.Main.Bridge.GetExistingUserByMXID(lookupCtx, owner)
	if err == nil && user != nil {
		if puppet, ok := user.DoublePuppet(lookupCtx).(*bridgev2matrix.ASIntent); ok && puppet.GetMXID() == owner {
			response, lookupErr := puppet.Matrix().GetPresence(lookupCtx, owner)
			err = lookupErr
			if ctx.Err() != nil || wa.presenceEpoch.Load() != epoch {
				return ctx.Err()
			}
			if err == nil && response != nil {
				available, known := matrixPresenceAvailable(string(response.Presence))
				if known {
					wa.matrixNativePresenceConfirmed = time.Now()
					presence := types.PresenceUnavailable
					if available {
						presence = types.PresenceAvailable
					}
					if !wa.matrixActivityUntil(epoch, time.Now()).IsZero() && !available {
						return wa.announceMatrixActivityLocked(ctx, force, epoch)
					}
					if err := wa.sendPresenceLocked(ctx, presence, force, epoch); err != nil {
						return err
					}
					wa.matrixActivityAnnounced = false
					return nil
				}
				err = errors.New("Matrix returned an unknown presence state")
			}
		} else {
			err = errors.New("Matrix owner double puppet is unavailable")
		}
	} else if err == nil {
		err = errors.New("Matrix owner is unavailable")
	}
	if !wa.matrixActivityUntil(epoch, time.Now()).IsZero() {
		return wa.announceMatrixActivityLocked(ctx, force, epoch)
	}
	// Expire activity-derived online state and bound the lifetime of stale
	// native online observations. A failed Matrix read is not fresh activity.
	// Failed sends retain the previous state for the next retry.
	if wa.matrixActivityAnnounced || (wa.lastPresenceEpoch == epoch && wa.lastPresence == types.PresenceAvailable &&
		!nativePresenceFresh(wa.matrixNativePresenceConfirmed, time.Now(), matrixNativePresenceMaxAge)) {
		if err := wa.sendPresenceLocked(ctx, types.PresenceUnavailable, false, epoch); err != nil {
			return err
		}
		wa.matrixActivityAnnounced = false
	}
	// If an initial pushname announcement is required but Matrix is not
	// reachable, announce our own account as unavailable, never a contact.
	// A failed ordinary refresh may retain only a recent native online state.
	if force && wa.presenceEpoch.Load() == epoch && (wa.lastPresenceEpoch != epoch || wa.lastPresence == "") {
		_ = wa.sendPresenceLocked(ctx, types.PresenceUnavailable, true, epoch)
	}
	return err
}

// Read the actual linked session's policy. Cache only our own boolean decision,
// not a pointer to whatsmeow's mutable privacy settings. A failed authoritative
// read is denied and retried at a bounded rate. Call with presenceMu held.
func (wa *WhatsAppClient) ownPresenceAllowedLocked(ctx context.Context, force bool) (bool, error) {
	epoch := wa.presenceEpoch.Load()
	now := time.Now()
	revision := wa.matrixPrivacyRevision.Load()
	interval := matrixPrivacyRefreshInterval
	if !wa.matrixPrivacyKnown {
		interval = matrixPresenceInterval
	}
	refresh := force || wa.matrixPrivacyCheckedRevision != revision || wa.matrixPrivacyEpoch != epoch || now.Sub(wa.matrixPrivacyChecked) >= interval
	if !refresh {
		return wa.matrixPrivacyKnown && wa.matrixPrivacyAllowed, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	settings, err := wa.Client.TryFetchPrivacySettings(ctx, true)
	if wa.presenceEpoch.Load() != epoch || wa.matrixPrivacyRevision.Load() != revision {
		return false, err
	}
	wa.matrixPrivacyChecked = time.Now()
	wa.matrixPrivacyEpoch = epoch
	wa.matrixPrivacyCheckedRevision = revision
	wa.matrixPrivacyKnown = err == nil && settings != nil && ctx.Err() == nil
	wa.matrixPrivacyAllowed = wa.matrixPrivacyKnown && matrixPresencePrivacyAllows(string(settings.Online), string(settings.LastSeen))
	return wa.matrixPrivacyAllowed, err
}

// A privacy change is not permission to announce activity. For legacy sessions
// only withdraw a state that this bridge previously published, never announce
// an online state solely because the account's visibility changed.
func (wa *WhatsAppClient) checkLegacyPresencePrivacy(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, matrixPresenceTimeout)
	defer cancel()
	wa.presenceMu.Lock()
	defer wa.presenceMu.Unlock()
	epoch := wa.presenceEpoch.Load()
	if wa.Client == nil || !wa.Client.IsConnected() || wa.lastPresenceEpoch != epoch || wa.lastPresence != types.PresenceAvailable {
		return
	}
	allowed, _ := wa.ownPresenceAllowedLocked(ctx, false)
	if !allowed && ctx.Err() == nil && wa.presenceEpoch.Load() == epoch {
		if err := wa.sendPresenceLocked(ctx, types.PresenceUnavailable, false, epoch); err != nil {
			zerolog.Ctx(ctx).Debug().Err(err).Msg("Failed to withdraw owner presence after privacy change")
		}
	}
}
