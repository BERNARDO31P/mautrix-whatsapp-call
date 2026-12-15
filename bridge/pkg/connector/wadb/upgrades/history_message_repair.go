package upgrades

import (
	"context"
	"fmt"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"google.golang.org/protobuf/proto"
)

const legacyHistoryPageSize = 128

type legacyHistoryRow struct {
	rowID      int64
	oldMessage string
	data       []byte
}

// The original SQLite sender migration wrote the old message ID into
// sender_jid and erased message_id. Only repair rows whose stored protobuf
// independently confirms that precise swap; the original sender was unknown.
func repairLegacyHistoryIDs(ctx context.Context, db *dbutil.Database) error {
	if db.Dialect != dbutil.SQLite {
		return nil
	}
	var cursor int64
	var hasCursor bool
	var repaired, retained int64
	for {
		result, err := db.Query(ctx, `
			SELECT rowid, sender_jid, data FROM whatsapp_history_sync_message
			WHERE message_id = '' AND sender_jid <> '' AND (NOT $1 OR rowid > $2)
			ORDER BY rowid LIMIT $3`, hasCursor, cursor, legacyHistoryPageSize)
		if err != nil {
			return fmt.Errorf("read legacy history row batch: %w", err)
		}
		rows := make([]legacyHistoryRow, 0, legacyHistoryPageSize)
		for result.Next() {
			var row legacyHistoryRow
			if err = result.Scan(&row.rowID, &row.oldMessage, &row.data); err != nil {
				result.Close()
				return fmt.Errorf("scan legacy history row batch: %w", err)
			}
			rows = append(rows, row)
		}
		err = result.Err()
		closeErr := result.Close()
		if err != nil {
			return fmt.Errorf("iterate legacy history row batch: %w", err)
		}
		if closeErr != nil {
			return fmt.Errorf("close legacy history row batch: %w", closeErr)
		}
		if len(rows) == 0 {
			break
		}
		cursor, hasCursor = rows[len(rows)-1].rowID, true
		for _, row := range rows {
			var envelope waHistorySync.HistorySyncMsg
			if err = proto.Unmarshal(row.data, &envelope); err != nil ||
				envelope.GetMessage().GetKey().GetID() != row.oldMessage {
				retained++
				continue
			}
			result, err := db.Exec(ctx, `
				UPDATE whatsapp_history_sync_message AS old SET sender_jid = '', message_id = $1
				WHERE old.rowid = $2 AND old.message_id = '' AND old.sender_jid = $1 AND old.data = $3
				  AND NOT EXISTS (
					SELECT 1 FROM whatsapp_history_sync_message AS current
					WHERE current.bridge_id = old.bridge_id AND current.user_login_id = old.user_login_id
					  AND current.chat_jid = old.chat_jid AND current.sender_jid = '' AND current.message_id = $1
				  )`, row.oldMessage, row.rowID, row.data)
			if err != nil {
				return fmt.Errorf("repair legacy history row: %w", err)
			}
			updated, err := result.RowsAffected()
			if err != nil {
				return fmt.Errorf("count repaired history row: %w", err)
			}
			if updated == 1 {
				repaired++
			} else if updated == 0 {
				retained++
			} else {
				return fmt.Errorf("legacy history repair affected %d rows for a single key", updated)
			}
		}
	}
	if retained > 0 {
		zerolog.Ctx(ctx).Warn().Int64("repaired", repaired).Int64("retained", retained).
			Msg("Legacy history repair retained ambiguous or conflicting rows")
	}
	return nil
}
