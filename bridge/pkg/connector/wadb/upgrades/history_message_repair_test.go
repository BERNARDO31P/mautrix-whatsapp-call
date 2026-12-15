//go:build cgo

package upgrades

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"google.golang.org/protobuf/proto"
)

func TestRepairLegacyHistoryIDsOnlyChangesConfirmedNoncollidingRows(t *testing.T) {
	sqlDB, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)
	db, err := dbutil.NewWithDB(sqlDB, "sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := db.Exec(ctx, `CREATE TABLE whatsapp_history_sync_message (
		bridge_id TEXT,user_login_id TEXT,chat_jid TEXT,sender_jid TEXT,message_id TEXT,
		timestamp BIGINT,data BLOB,inserted_time BIGINT,
		PRIMARY KEY(bridge_id,user_login_id,chat_jid,sender_jid,message_id))`); err != nil {
		t.Fatal(err)
	}
	insert := func(login, sender, id, envelopeID string) {
		t.Helper()
		payload, err := proto.Marshal(&waHistorySync.HistorySyncMsg{
			Message: &waWeb.WebMessageInfo{Key: &waCommon.MessageKey{ID: proto.String(envelopeID)}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(ctx, `INSERT INTO whatsapp_history_sync_message VALUES ('bridge',$1,'chat',$2,$3,9,$4,10)`,
			login, sender, id, payload); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < legacyHistoryPageSize+1; i++ {
		id := fmt.Sprintf("old-%03d", i)
		insert("login", id, "", id)
	}
	insert("login", "conflict", "", "conflict")
	insert("login", "", "conflict", "conflict")
	insert("other", "conflict", "", "conflict")
	insert("login", "not-matching", "", "other-id")
	insert("login", "real-sender", "real-id", "real-id")
	if err := db.DoTxn(ctx, nil, func(ctx context.Context) error { return repairLegacyHistoryIDs(ctx, db) }); err != nil {
		t.Fatal(err)
	}
	var fixed, retained, normal, other int
	for _, check := range []struct {
		q string
		n *int
	}{
		{`SELECT COUNT(*) FROM whatsapp_history_sync_message WHERE message_id LIKE 'old-%' AND sender_jid='' AND timestamp=9 AND inserted_time=10`, &fixed},
		{`SELECT COUNT(*) FROM whatsapp_history_sync_message WHERE message_id='' AND user_login_id='login'`, &retained},
		{`SELECT COUNT(*) FROM whatsapp_history_sync_message WHERE message_id='real-id' AND sender_jid='real-sender'`, &normal},
		{`SELECT COUNT(*) FROM whatsapp_history_sync_message WHERE message_id='conflict' AND sender_jid='' AND user_login_id='other'`, &other},
	} {
		if err := db.QueryRow(ctx, check.q).Scan(check.n); err != nil {
			t.Fatal(err)
		}
	}
	if fixed != legacyHistoryPageSize+1 || retained != 2 || normal != 1 || other != 1 {
		t.Fatalf("unexpected results: fixed %d retained %d normal %d other login %d", fixed, retained, normal, other)
	}
}
