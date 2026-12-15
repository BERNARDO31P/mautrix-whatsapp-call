package wadb

import (
	"context"
	"fmt"
	"time"

	"go.mau.fi/util/dbutil"
	"go.mau.fi/util/exslices"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

type MessageQuery struct {
	BridgeID networkid.BridgeID
	*dbutil.Database
}

const (
	insertHistorySyncMessageQuery = `
		INSERT INTO whatsapp_history_sync_message (bridge_id, user_login_id, chat_jid, sender_jid, message_id, timestamp, data, inserted_time)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (bridge_id, user_login_id, chat_jid, sender_jid, message_id) DO NOTHING
	`
	getHistorySyncMessagesBetweenQueryTemplate = `
		SELECT sender_jid, message_id, timestamp, inserted_time, data FROM whatsapp_history_sync_message
		WHERE bridge_id=$1 AND user_login_id=$2 AND chat_jid=$3
			%s
		ORDER BY timestamp DESC, sender_jid DESC, message_id DESC
		%s
	`
	deleteAcknowledgedHistorySyncMessageQuery = `
		DELETE FROM whatsapp_history_sync_message
		WHERE bridge_id=$1 AND user_login_id=$2 AND chat_jid=$3
		    AND sender_jid=$4 AND message_id=$5 AND timestamp=$6 AND inserted_time=$7 AND data=$8
	`
	deleteAllHistorySyncMessagesQuery       = "DELETE FROM whatsapp_history_sync_message WHERE bridge_id=$1 AND user_login_id=$2"
	conversationHasHistorySyncMessagesQuery = `
		SELECT EXISTS(
		    SELECT 1 FROM whatsapp_history_sync_message
			WHERE bridge_id=$1 AND user_login_id=$2 AND chat_jid=$3
		)
	`
)

type HistorySyncMessageTuple struct {
	Info    *types.MessageInfo
	Message []byte
}

func (t *HistorySyncMessageTuple) GetMassInsertValues() [4]any {
	return [4]any{t.Info.Sender.ToNonAD(), t.Info.ID, t.Info.Timestamp.Unix(), t.Message}
}

var batchInsertHistorySyncMessage = dbutil.NewMassInsertBuilder[*HistorySyncMessageTuple, [4]any](
	insertHistorySyncMessageQuery, "($1, $2, $3, $%d, $%d, $%d, $%d, $4)",
)

func (mq *MessageQuery) Put(ctx context.Context, loginID networkid.UserLoginID, chatJID types.JID, messages []*HistorySyncMessageTuple) error {
	return mq.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, chunk := range exslices.Chunk(messages, 50) {
			query, params := batchInsertHistorySyncMessage.Build([4]any{mq.BridgeID, loginID, chatJID, time.Now().Unix()}, chunk)
			_, err := mq.Exec(ctx, query, params...)
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// HistorySyncCursor is an exclusive descending page boundary. Scope is
// supplied independently by the bridge, login and chat in every query.
type HistorySyncCursor struct {
	Timestamp int64  `json:"t"`
	SenderJID string `json:"s"`
	MessageID string `json:"m"`
}

type StoredHistoryMessage struct {
	Key          HistorySyncCursor
	InsertedTime int64
	Data         []byte
	Message      *waWeb.WebMessageInfo
}

func scanStoredHistoryMessage(rows dbutil.Scannable) (StoredHistoryMessage, error) {
	var row StoredHistoryMessage
	err := rows.Scan(&row.Key.SenderJID, &row.Key.MessageID, &row.Key.Timestamp, &row.InsertedTime, &row.Data)
	if err != nil {
		return row, err
	}
	var historySyncMsg waHistorySync.HistorySyncMsg
	if err = proto.Unmarshal(row.Data, &historySyncMsg); err != nil {
		return row, fmt.Errorf("failed to unmarshal history message: %w", err)
	}
	row.Message = historySyncMsg.GetMessage()
	return row, nil
}

var storedHistoryMessageConverter = dbutil.ConvertRowFn[StoredHistoryMessage](scanStoredHistoryMessage)

func (mq *MessageQuery) GetBetween(ctx context.Context, loginID networkid.UserLoginID, chatJID types.JID, startTime, endTime *time.Time, cursor *HistorySyncCursor, limit int) ([]StoredHistoryMessage, error) {
	whereClauses := ""
	args := []any{mq.BridgeID, loginID, chatJID}
	if startTime != nil {
		whereClauses += fmt.Sprintf(" AND timestamp >= $%d", len(args)+1)
		args = append(args, startTime.Unix())
	}
	if endTime != nil {
		whereClauses += fmt.Sprintf(" AND timestamp <= $%d", len(args)+1)
		args = append(args, endTime.Unix())
	}
	if cursor != nil {
		n := len(args) + 1
		whereClauses += fmt.Sprintf(" AND (timestamp, sender_jid, message_id) < ($%d, $%d, $%d)", n, n+1, n+2)
		args = append(args, cursor.Timestamp, cursor.SenderJID, cursor.MessageID)
	}
	limitClause := ""
	if limit > 0 {
		limitClause = fmt.Sprintf("LIMIT %d", limit)
	}
	query := fmt.Sprintf(getHistorySyncMessagesBetweenQueryTemplate, whereClauses, limitClause)
	return storedHistoryMessageConverter.NewRowIter(mq.Query(ctx, query, args...)).AsList()
}

// DeleteAcknowledged deletes only the exact previously read rows already
// observed in the destination. It cannot remove a later same-second insert.
func (mq *MessageQuery) DeleteAcknowledged(ctx context.Context, loginID networkid.UserLoginID, chatJID types.JID, rows []StoredHistoryMessage) error {
	if len(rows) == 0 {
		return nil
	}
	return mq.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, row := range rows {
			_, err := mq.Exec(ctx, deleteAcknowledgedHistorySyncMessageQuery,
				mq.BridgeID, loginID, chatJID, row.Key.SenderJID, row.Key.MessageID,
				row.Key.Timestamp, row.InsertedTime, row.Data)
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func (mq *MessageQuery) DeleteAll(ctx context.Context, loginID networkid.UserLoginID) error {
	_, err := mq.Exec(ctx, deleteAllHistorySyncMessagesQuery, mq.BridgeID, loginID)
	return err
}

func (mq *MessageQuery) ConversationHasMessages(ctx context.Context, loginID networkid.UserLoginID, chatJID types.JID) (exists bool, err error) {
	err = mq.QueryRow(ctx, conversationHasHistorySyncMessagesQuery, mq.BridgeID, loginID, chatJID).Scan(&exists)
	return
}
