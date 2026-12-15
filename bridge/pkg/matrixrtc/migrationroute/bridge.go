// Package migrationroute checks the database side of an exact legacy call
// route. A successful lookup is evidence, not a call authorization.
package migrationroute

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

var ErrRouteEvidence = errors.New("legacy call route not established by the bridge database")

type Selector struct {
	BridgeID, Room, Login, Caller string
	Direction                     string
}

// BridgeEvidence is only the narrow relevant projection of the connector DB.
// The caller must bind OtherUser to the ghost using the existing bridge
// namespace, compare Peer and Room with an independent Matrix observation, and
// verify that same ghost's trust in the exact caller device.
type BridgeEvidence struct {
	Selector
	Peer, OtherUser string
	Group           bool
}

const lookup = `
WITH room AS (
	SELECT bridge_id, id, receiver, room_type, other_user_id, user_blocked
	FROM portal WHERE bridge_id=$1 AND mxid=$2
)
SELECT p.id, p.receiver, p.room_type, COALESCE(p.other_user_id, ''), p.user_blocked,
	(SELECT COUNT(*) FROM room),
	(SELECT COUNT(*) FROM user_portal a WHERE a.bridge_id=p.bridge_id AND
		a.portal_id=p.id AND a.portal_receiver=p.receiver AND a.login_id=l.id AND a.user_mxid=l.user_mxid),
	(SELECT COUNT(*) FROM user_portal a WHERE a.bridge_id=p.bridge_id AND
		a.portal_id=p.id AND a.portal_receiver=p.receiver AND a.user_mxid=l.user_mxid)
FROM room p JOIN user_login l ON l.bridge_id=p.bridge_id
WHERE l.id=$3 AND l.user_mxid=$4
LIMIT 2
`

func clean(value string, limit int) bool {
	return len(value) > 0 && len(value) <= limit && strings.IndexFunc(value, func(r rune) bool {
		return r <= ' ' || r == 127 || r == '*' || r == '\\'
	}) < 0
}

func hasServer(value string, sigil byte) bool {
	if !clean(value, 512) || value[0] != sigil {
		return false
	}
	local, server, ok := strings.Cut(value[1:], ":")
	return ok && local != "" && server != ""
}

func directionOK(d string) bool { return d == "incoming" || d == "outgoing" }

func kind(peer string) (group, ok bool) {
	local, domain, exists := strings.Cut(peer, "@")
	if !exists || len(local) == 0 || len(local) > 80 ||
		strings.IndexFunc(local, func(r rune) bool { return (r < '0' || r > '9') && r != '-' }) >= 0 {
		return false, false
	}
	switch domain {
	case "g.us":
		return true, true
	case "s.whatsapp.net", "lid":
		return false, !strings.Contains(local, "-")
	default:
		return false, false
	}
}

// ReadBridgeEvidence checks only the supplied exact selector in one SELECT,
// usable with SQLite mode=ro or a PostgreSQL read-only role. It never opens an
// active connector, reads login credentials, or chooses between accounts.
// Even an exact DB match cannot show whether the login is currently connected;
// application of the resulting evidence still depends on the normal checks.
func ReadBridgeEvidence(ctx context.Context, db *sql.DB, want Selector) (BridgeEvidence, error) {
	if ctx == nil || db == nil || ctx.Err() != nil || !hasServer(want.Room, '!') || !hasServer(want.Caller, '@') ||
		!clean(want.Login, 256) || (want.BridgeID != "" && !clean(want.BridgeID, 256)) || !directionOK(want.Direction) {
		return BridgeEvidence{}, ErrRouteEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, lookup, want.BridgeID, want.Room, want.Login, want.Caller)
	if err != nil {
		return BridgeEvidence{}, ErrRouteEvidence
	}
	defer rows.Close()
	if !rows.Next() {
		return BridgeEvidence{}, ErrRouteEvidence
	}
	var peer, receiver, roomKind, other string
	var blocked bool
	var roomCount, exactAssoc, userAssoc int
	if rows.Scan(&peer, &receiver, &roomKind, &other, &blocked, &roomCount, &exactAssoc, &userAssoc) != nil ||
		rows.Next() || rows.Err() != nil || ctx.Err() != nil || roomCount != 1 || blocked {
		return BridgeEvidence{}, ErrRouteEvidence
	}
	group, valid := kind(peer)
	if !valid || (group && roomKind != "") || (!group && (roomKind != "dm" || !clean(other, 512))) {
		return BridgeEvidence{}, ErrRouteEvidence
	}
	if receiver == "" {
		// Incoming group calls carry the exact logged-in provider
		// account; outgoing calls use live preferred-login selection.
		// A snapshot cannot prove which of several accounts was online.
		if !group || exactAssoc != 1 || (want.Direction == "outgoing" && userAssoc != 1) {
			return BridgeEvidence{}, ErrRouteEvidence
		}
	} else if receiver != want.Login {
		return BridgeEvidence{}, ErrRouteEvidence
	}
	return BridgeEvidence{Selector: want, Peer: peer, OtherUser: other, Group: group}, nil
}

// CandidateLogins enumerates existing DB associations for one exact
// bot-observed Matrix room and caller. It does not rank logins, approve a
// route, or infer a default account. ReadBridgeEvidence must still confirm
// the requested direction and current portal binding.
func CandidateLogins(ctx context.Context, db *sql.DB, bridgeID, room, caller string) ([]string, error) {
	if ctx == nil || ctx.Err() != nil || db == nil || !hasServer(room, '!') || !hasServer(caller, '@') ||
		(bridgeID != "" && !clean(bridgeID, 256)) {
		return nil, ErrRouteEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	const query = `
	WITH selected AS (
	  SELECT bridge_id,id,receiver,room_type,user_blocked FROM portal WHERE bridge_id=$1 AND mxid=$2
	)
	SELECT l.id FROM selected p JOIN user_login l ON l.bridge_id=p.bridge_id AND l.user_mxid=$3
	WHERE (SELECT COUNT(*) FROM selected)=1 AND NOT p.user_blocked AND
	  ((p.receiver<>'' AND l.id=p.receiver) OR
	   (p.receiver='' AND p.room_type='' AND EXISTS (
	      SELECT 1 FROM user_portal a WHERE a.bridge_id=p.bridge_id AND a.portal_id=p.id
	      AND a.portal_receiver=p.receiver AND a.user_mxid=l.user_mxid AND a.login_id=l.id
	   )))
	ORDER BY l.id LIMIT 33`
	rows, e := db.QueryContext(ctx, query, bridgeID, room, caller)
	if e != nil {
		return nil, ErrRouteEvidence
	}
	defer rows.Close()
	result := []string{}
	var previous string
	for rows.Next() {
		var s string
		if rows.Scan(&s) != nil || len(result) >= 32 || !clean(s, 256) || s == previous {
			return nil, ErrRouteEvidence
		}
		result = append(result, s)
		previous = s
	}
	if rows.Err() != nil || ctx.Err() != nil {
		return nil, ErrRouteEvidence
	}
	return result, nil
}
