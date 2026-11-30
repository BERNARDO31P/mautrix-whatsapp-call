package connector

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	bridgev2matrix "maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

func (wa *WhatsAppClient) handleContactPresence(evt *events.Presence) {
	if evt != nil {
		wa.contactPresenceLive.observe(evt.From.ToNonAD().String(), wa.presenceEpoch.Load(), !evt.Unavailable, evt.LastSeen, time.Now())
	}
}

var errContactPresenceDenied = errors.New("contact presence not authorized")
var errContactPresenceBusy = errors.New("contact presence request busy")

func (wa *WhatsAppClient) contactPresenceAuthorized(ctx context.Context, room id.RoomID) (types.JID, contactPresenceScope, error) {
	var empty contactPresenceScope
	if wa.Main == nil || !wa.Main.Config.ContactPresence || !wa.matrixPresenceEnabled() || wa.Client == nil || !wa.Client.IsConnected() || !wa.IsLoggedIn() || room == "" {
		return types.EmptyJID, empty, errContactPresenceDenied
	}
	if wa.Main.Bridge.GetCachedUserLoginByID(wa.UserLogin.ID) != wa.UserLogin || !wa.Client.ErrorOnSubscribePresenceWithoutToken {
		return types.EmptyJID, empty, errContactPresenceDenied
	}
	portal, err := wa.Main.Bridge.DB.Portal.GetByMXID(ctx, room)
	if err != nil || portal == nil || portal.MXID != room || portal.RoomType != database.RoomTypeDM || portal.Receiver != wa.UserLogin.ID || portal.OtherUserID == "" || portal.UserBlocked || portal.MessageRequest {
		return types.EmptyJID, empty, errContactPresenceDenied
	}
	peer, err := waid.ParsePortalID(portal.ID)
	if err != nil || peer.User == "" || peer != peer.ToNonAD() || (peer.Server != types.DefaultUserServer && peer.Server != types.HiddenUserServer) || wa.IsOwnJID(peer) || waid.MakeUserID(peer) != portal.OtherUserID {
		return types.EmptyJID, empty, errContactPresenceDenied
	}
	// The cached WhatsApp blocklist is updated before queued Matrix portal
	// changes are applied. Deny during a refresh instead of trusting a stale
	// portal flag. The upstream list covers both LID and phone-number JIDs.
	if !wa.blocklistLock.TryLock() {
		return types.EmptyJID, empty, errContactPresenceDenied
	}
	metadata, ok := wa.UserLogin.Metadata.(*waid.UserLoginMetadata)
	blockedOrUnknown := !ok || metadata == nil || metadata.Blocklist == nil || metadata.Blocklist.IsBlocked(peer)
	wa.blocklistLock.Unlock()
	if blockedOrUnknown {
		return types.EmptyJID, empty, errContactPresenceDenied
	}
	association, err := wa.Main.Bridge.DB.UserPortal.Get(ctx, wa.UserLogin.UserLogin, portal.PortalKey)
	if err != nil || association == nil {
		return types.EmptyJID, empty, errContactPresenceDenied
	}
	// Read authoritative membership rather than the potentially stale appservice cache.
	mx, ok := wa.Main.Bridge.Matrix.(*bridgev2matrix.Connector)
	if !ok || mx.Bot == nil || mx.Bot.Client == nil {
		return types.EmptyJID, empty, errContactPresenceDenied
	}
	scope := contactPresenceScope{viewer: wa.UserLogin.UserMXID.String(), login: string(wa.UserLogin.ID), ghost: wa.Main.Bridge.Matrix.FormatGhostMXID(portal.OtherUserID).String()}
	if !scope.valid() {
		return types.EmptyJID, empty, errContactPresenceDenied
	}
	// Both participants must still be joined. A portal record can outlive the
	// ghost's membership, and the client-side room hint is not authoritative.
	for _, userID := range []string{scope.viewer, scope.ghost} {
		var member event.MemberEventContent
		err = mx.Bot.Client.StateEvent(ctx, room, event.StateMember, userID, &member)
		if err != nil || member.Membership != event.MembershipJoin || ctx.Err() != nil {
			return types.EmptyJID, empty, errContactPresenceDenied
		}
	}
	return peer, scope, nil
}

// The transport requests only an explicitly opened, existing DM. No background
// polling, contact enumeration, privacy changes or alternate-account fallback.
func (wa *WhatsAppClient) getLiveContactPresence(ctx context.Context, room id.RoomID, member id.UserID, revision uint64) (*scopedMatrixPresenceEvent, error) {
	epoch := wa.presenceEpoch.Load()
	peer, scope, err := wa.contactPresenceAuthorized(ctx, room)
	if err != nil {
		return nil, err
	}
	p := &wa.contactPresenceLive
	if epoch != wa.presenceEpoch.Load() || (member != "" && scope.ghost != member.String()) {
		return nil, errContactPresenceDenied
	}
	r := p.begin(peer.String(), scope, epoch, revision, time.Now())
	if r == nil {
		return nil, errContactPresenceBusy
	}
	defer p.finish(r)
	if epoch != wa.presenceEpoch.Load() || revision != p.policyRevision() || ctx.Err() != nil {
		return nil, errContactPresenceDenied
	}
	// The upstream method requires a valid privacy token for this client.
	// A successful send is not proof that the server will share presence.
	if err = wa.Client.SubscribePresence(ctx, peer); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.closed:
		return nil, errContactPresenceDenied
	case <-r.changed:
	}
	// Recheck the actual room and login association after the remote request.
	confirmedPeer, confirmedScope, err := wa.contactPresenceAuthorized(ctx, room)
	if err != nil || confirmedPeer != peer || confirmedScope != scope {
		return nil, errContactPresenceDenied
	}
	if ctx.Err() != nil {
		return nil, errContactPresenceDenied
	}
	result := p.project(r, scope, wa.presenceEpoch.Load(), time.Now())
	if result == nil {
		return nil, errContactPresenceDenied
	}
	return result, nil
}

func (wa *WhatsAppConnector) registerContactPresenceProvisioning() {
	if !wa.Config.ContactPresence || wa.Bridge.Background {
		return
	}
	matrix, ok := wa.Bridge.Matrix.(bridgev2.MatrixConnectorWithProvisioning)
	if !ok {
		return
	}
	prov := matrix.GetProvisioning()
	if prov == nil || prov.GetRouter() == nil {
		return
	}
	prov.GetRouter().HandleFunc("POST /v3/whatsapp/contact_presence", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Pragma", "no-cache")
		viewer := prov.GetUser(r)
		query := r.URL.Query()
		member := id.UserID(query.Get("member_id"))
		if viewer == nil || len(query["user_id"]) != 1 || len(query["login_id"]) > 1 || len(query["member_id"]) > 1 || (len(query["login_id"]) == 0 && member == "") || (len(query["login_id"]) == 1 && query.Get("login_id") == "") || (len(query["member_id"]) == 1 && member == "") {
			writeRTCCallLinkJSON(w, 400, map[string]string{"errcode": "M_INVALID_PARAM"})
			return
		}
		room, valid := decodeContactPresenceRoom(w, r)
		if !valid {
			writeRTCCallLinkJSON(w, 400, map[string]string{"errcode": "M_BAD_JSON"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), contactPresenceRequestTimeout)
		defer cancel()
		var login *bridgev2.UserLogin
		if len(query["login_id"]) == 1 {
			var failed bool
			login, failed = prov.GetExplicitLoginForRequest(w, r)
			if failed {
				return
			}
		} else {
			// A room with a nonempty receiver explicitly identifies the linked
			// account. Never select a default login or search other accounts.
			portal, err := wa.Bridge.DB.Portal.GetByMXID(ctx, room)
			if err == nil && portal != nil && portal.MXID == room && portal.RoomType == database.RoomTypeDM && portal.Receiver != "" && portal.OtherUserID != "" && wa.Bridge.Matrix.FormatGhostMXID(portal.OtherUserID) == member {
				login = wa.Bridge.GetCachedUserLoginByID(portal.Receiver)
			}
		}
		if login == nil || login.UserMXID != viewer.MXID {
			writeRTCCallLinkJSON(w, 404, map[string]string{"errcode": "M_NOT_FOUND"})
			return
		}
		client, ok := login.Client.(*WhatsAppClient)
		if !ok || client == nil || client.Main != wa || client.UserLogin != login {
			writeRTCCallLinkJSON(w, 404, map[string]string{"errcode": "M_NOT_FOUND"})
			return
		}
		epoch := client.presenceEpoch.Load()
		revision := client.contactPresenceLive.policyRevision()
		result, err := client.getLiveContactPresence(ctx, room, member, revision)
		if errors.Is(err, errContactPresenceBusy) {
			writeRTCCallLinkJSON(w, 429, map[string]string{"errcode": "M_LIMIT_EXCEEDED"})
			return
		}
		if errors.Is(err, errContactPresenceDenied) {
			writeRTCCallLinkJSON(w, 403, map[string]string{"errcode": "M_FORBIDDEN"})
			return
		}
		if err != nil || result == nil {
			writeRTCCallLinkJSON(w, 200, map[string]string{"presence": "unknown"})
			return
		}
		if client.presenceEpoch.Load() != epoch || client.contactPresenceLive.policyRevision() != revision || ctx.Err() != nil || wa.Bridge.GetCachedUserLoginByID(login.ID) != login {
			writeRTCCallLinkJSON(w, 403, map[string]string{"errcode": "M_FORBIDDEN"})
			return
		}
		writeRTCCallLinkJSON(w, 200, result)
	})
}

// Only the existing room is accepted: no arbitrary remote identifier, duplicate
// keys, null values, or trailing JSON documents.
func decodeContactPresenceRoom(w http.ResponseWriter, r *http.Request) (id.RoomID, bool) {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	start, err := d.Token()
	if err != nil || start != json.Delim('{') {
		return "", false
	}
	key, err := d.Token()
	if err != nil || key != "room_id" {
		return "", false
	}
	var room *id.RoomID
	if d.Decode(&room) != nil || room == nil || *room == "" {
		return "", false
	}
	end, err := d.Token()
	if err != nil || end != json.Delim('}') || d.Decode(new(any)) != io.EOF {
		return "", false
	}
	return *room, true
}
