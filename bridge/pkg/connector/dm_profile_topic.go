package connector

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/jsontime"
	"go.mau.fi/util/ptr"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

func isDMProfileServer(server string) bool {
	return server == types.DefaultUserServer || server == types.HiddenUserServer
}

func (wa *WhatsAppClient) eligibleDMProfile(portal *bridgev2.Portal) (types.JID, bool) {
	if portal == nil || portal.MXID == "" || portal.RoomType != database.RoomTypeDM || portal.Receiver != wa.UserLogin.ID {
		return types.JID{}, false
	}
	jid, err := waid.ParsePortalID(portal.ID)
	return jid, err == nil && isDMProfileServer(jid.Server) && !wa.IsOwnJID(jid)
}

// Ordinary room resyncs must not repeatedly fetch About or overwrite custom topics.
// Existing DMs are serviced by the dedicated profile scheduler instead.
func (wa *WhatsAppClient) applyDMProfileTopic(ctx context.Context, jid types.JID, info *bridgev2.ChatInfo, existing ...*bridgev2.Portal) {
	if !wa.Main.Config.DMProfileTopic || !isDMProfileServer(jid.Server) || wa.IsOwnJID(jid) {
		return
	}
	info.Topic = nil
	var portal *bridgev2.Portal
	var err error
	if len(existing) > 0 {
		portal = existing[0]
	} else {
		portal, err = wa.Main.Bridge.GetExistingPortalByKey(ctx, wa.makeWAPortalKey(jid))
		if err != nil {
			zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to look up DM profile portal")
			return
		}
	}
	if portal != nil && portal.MXID != "" {
		return
	}
	info.Topic = ptr.Ptr(PrivateChatTopic)
	topic, err := wa.fetchDMProfileTopic(ctx, jid)
	if err != nil {
		zerolog.Ctx(ctx).Debug().Err(err).Msg("Failed to fetch initial DM profile topic")
		return
	}
	info.Topic = &topic
	info.ExtraUpdates = bridgev2.MergeExtraUpdaters(info.ExtraUpdates, recordDMProfileTopic(topic))
}

// Serialize and pace About queries, including room creation, per WhatsApp login.
func (wa *WhatsAppClient) fetchDMProfileTopic(ctx context.Context, jid types.JID) (string, error) {
	if wa.Client == nil || !wa.Client.IsConnected() || !wa.IsLoggedIn() {
		return "", errors.New("WhatsApp disconnected")
	}
	select {
	case wa.dmProfileRequestSlot <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	defer func() { <-wa.dmProfileRequestSlot }()
	if time.Now().Before(wa.dmProfileBackoffUntil) {
		return "", errDMProfileBackoff
	}
	if delay := time.Until(wa.dmProfileNextRequest); delay > 0 && !waitMetadata(ctx, delay) {
		return "", ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	wa.dmProfileNextRequest = time.Now().Add(dmProfileRequestSpacing)
	queryCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	profiles, err := wa.Client.GetUserInfo(queryCtx, []types.JID{jid})
	if err != nil {
		if isMetadataRateLimited(err) {
			// The server returned rate-overlimit. Never retry on another JID or
			// bypass the cooldown with a manual request.
			wa.dmProfileBackoffUntil = time.Now().Add(dmProfileRateLimitCooldown)
			return "", fmt.Errorf("%w: %v", errDMProfileBackoff, err)
		}
		return "", fmt.Errorf("WhatsApp profile lookup: %w", err)
	}
	profile, ok := profiles[jid]
	if !ok {
		return "", errors.New("WhatsApp profile missing from response")
	}
	pn := jid
	if jid.Server == types.HiddenUserServer {
		pn, err = wa.GetStore().LIDs.GetPNForLID(queryCtx, jid)
		if err != nil {
			return "", fmt.Errorf("resolve profile phone number: %w", err)
		}
	}
	phone := ""
	if pn.Server == types.DefaultUserServer && pn.User != "" && isOnlyNumbers(pn.User) {
		phone = "+" + pn.User
	}
	return formatDMProfileTopic(profile.Status, phone), nil
}

func recordDMProfileTopic(topic string) bridgev2.ExtraUpdater[*bridgev2.Portal] {
	return func(_ context.Context, portal *bridgev2.Portal) bool {
		if portal.Topic != topic || !portal.TopicSet {
			return false
		}
		meta := portal.Metadata.(*waid.PortalMetadata)
		meta.DMProfileTopic = topic
		meta.DMProfileLastSync = jsontime.UnixNow()
		return true // database metadata only, not a Matrix state write
	}
}

func (wa *WhatsAppClient) readDMProfileTopic(ctx context.Context, portal *bridgev2.Portal) (string, error) {
	getter, ok := wa.Main.Bridge.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
	if !ok {
		return "", errors.New("Matrix connector cannot read room state")
	}
	evt, err := getter.GetStateEvent(ctx, portal.MXID, event.StateTopic, "")
	if err != nil && errors.Is(err, mautrix.MNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if evt == nil {
		return "", errors.New("empty Matrix topic response")
	}
	return evt.Content.AsTopic().Topic, nil
}
