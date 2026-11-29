package connector

import (
	"context"
	"errors"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

const (
	dmProfileScanInterval   = 5 * time.Minute
	dmProfileRequestSpacing = 15 * time.Second
	dmProfileAttemptTimeout = 90 * time.Second
)

func (wa *WhatsAppClient) dmProfileLoop(ctx context.Context) {
	// The previous loop is cancelled by startLoops before starting a replacement.
	// Wait for it to finish rather than starting overlapping full sweeps.
	wa.dmProfileSweepLock.Lock()
	defer wa.dmProfileSweepLock.Unlock()
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	pending := make(map[networkid.PortalKey]bool)
	for ctx.Err() == nil {
		force := false
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-wa.dmProfileWake:
			force = true
		}
		if !wa.IsLoggedIn() || !wa.Client.IsConnected() {
			// Manual requests survive transient disconnects.
			if force {
				select {
				case wa.dmProfileWake <- struct{}{}:
				default:
				}
			}
			if !waitMetadata(ctx, 30*time.Second) {
				return
			}
		} else {
			wa.sweepDMProfiles(ctx, force, pending)
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(dmProfileScanInterval)
	}
}

func (wa *WhatsAppClient) sweepDMProfiles(ctx context.Context, force bool, pending map[networkid.PortalKey]bool) {
	log := zerolog.Ctx(ctx)
	portals, err := wa.Main.Bridge.GetAllPortalsWithMXID(ctx)
	if err != nil {
		log.Warn().Err(err).Msg("Failed to enumerate DM profile portals")
		return
	}
	var eligible, due, updated, unchanged, custom, failed, notDue int
	active := make(map[networkid.PortalKey]bool)
	for _, portal := range portals {
		if _, ok := wa.eligibleDMProfile(portal); ok {
			active[portal.PortalKey] = true
			if force {
				pending[portal.PortalKey] = true
			}
		}
	}
	for key := range pending {
		if !active[key] {
			delete(pending, key)
		}
	}
	eligible = len(active)
	defer func() {
		log.Info().Bool("manual", force).Int("eligible", eligible).Int("due", due).
			Int("updated", updated).Int("unchanged", unchanged).Int("custom", custom).
			Int("not_due", notDue).Int("manual_pending", len(pending)).Int("failed", failed).
			Bool("cancelled", ctx.Err() != nil).Msg("DM profile sweep finished")
	}()
	for _, portal := range portals {
		if ctx.Err() != nil {
			return
		}
		if portal == nil || !active[portal.PortalKey] {
			continue
		}
		// Check due metadata inside the serialized portal event lane, avoiding
		// concurrent reads of mutable timestamps. Only actual WA lookups are paced.
		outcome, err := wa.refreshDMProfilePortal(ctx, portal, pending[portal.PortalKey])
		if err != nil {
			failed++
			if errors.Is(err, errDMProfileBackoff) {
				log.Warn().Err(err).Msg("DM profile sweep paused due to WhatsApp rate limit; remaining rooms stay due")
				return
			}
			log.Warn().Err(err).Str("portal_id", string(portal.ID)).Msg("DM profile refresh failed; will retry on next due scan")
			continue
		}
		delete(pending, portal.PortalKey)
		switch outcome {
		case "updated":
			updated++
		case "unchanged":
			unchanged++
		case "custom":
			custom++
		case "not_due":
			notDue++
			continue
		default:
			failed++
		}
		due++
	}
}

// Run metadata-only updates in the existing portal event lane. Wait for its
// post-handler before admitting the next room, rather than flooding the queue.
func (wa *WhatsAppClient) refreshDMProfilePortal(ctx context.Context, portal *bridgev2.Portal, force bool) (string, error) {
	attempt, cancel := context.WithTimeout(ctx, dmProfileAttemptTimeout)
	defer cancel()
	type result struct {
		outcome string
		err     error
	}
	done := make(chan result, 1)
	finish := func(outcome string, err error) {
		select {
		case done <- result{outcome, err}:
		default:
		}
	}
	outcome, expected := "", ""
	queued := wa.UserLogin.QueueRemoteEvent(&simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventChatResync,
			PortalKey: portal.PortalKey,
			PostHandleFunc: func(_ context.Context, current *bridgev2.Portal) {
				if attempt.Err() != nil {
					return
				}
				if outcome == "updated" {
					topic, err := wa.readDMProfileTopic(attempt, current)
					if err != nil || topic != expected || !current.TopicSet {
						if err == nil {
							err = errors.New("Matrix topic update not confirmed")
						}
						finish("", err)
						return
					}
				}
				if outcome == "" {
					finish("", errors.New("profile event did not run"))
					return
				}
				finish(outcome, nil)
			},
		},
		GetChatInfoFunc: func(_ context.Context, current *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
			fail := func(err error) (*bridgev2.ChatInfo, error) { finish("", err); return nil, err }
			if err := attempt.Err(); err != nil {
				return fail(err)
			}
			jid, ok := wa.eligibleDMProfile(current)
			if !ok {
				return fail(errors.New("portal no longer eligible"))
			}
			meta := current.Metadata.(*waid.PortalMetadata)
			info := &bridgev2.ChatInfo{}
			if !dmProfileDue(meta.DMProfileLastSync.Time, time.Now(), force) {
				outcome = "not_due"
				return info, nil
			}
			old, err := wa.readDMProfileTopic(attempt, current)
			if err != nil {
				return fail(err)
			}
			if !canReplaceDMProfileTopic(old, meta.DMProfileTopic) {
				outcome = "custom"
				info.ExtraUpdates = func(_ context.Context, p *bridgev2.Portal) bool {
					p.Metadata.(*waid.PortalMetadata).DMProfileLastSync = jsontime.UnixNow()
					return true
				}
				return info, nil
			}
			expected, err = wa.fetchDMProfileTopic(attempt, jid)
			if err != nil {
				return fail(err)
			}
			// Re-read after the network request to avoid overwriting a user's
			// intervening room description edit. Matrix has no state CAS.
			latest, err := wa.readDMProfileTopic(attempt, current)
			if err != nil {
				return fail(err)
			}
			if latest != old {
				return fail(errors.New("room topic changed during profile lookup"))
			}
			if expected == latest {
				outcome = "unchanged"
				info.ExtraUpdates = func(_ context.Context, p *bridgev2.Portal) bool {
					m := p.Metadata.(*waid.PortalMetadata)
					m.DMProfileTopic = expected
					m.DMProfileLastSync = jsontime.UnixNow()
					return true
				}
			} else {
				outcome = "updated"
				info.Topic = &expected
				info.ExtraUpdates = recordDMProfileTopic(expected)
			}
			return info, nil
		},
	})
	if !queued.Success {
		return "", errors.New("portal event queue rejected profile refresh")
	}
	select {
	case <-attempt.Done():
		return "", attempt.Err()
	case res := <-done:
		return res.outcome, res.err
	}
}
