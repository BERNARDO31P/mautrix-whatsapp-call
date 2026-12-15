package upgrades

import (
	"testing"

	"go.mau.fi/util/dbutil"
)

func TestHistorySchemaRevisionIsDialectSpecific(t *testing.T) {
	if got := len(ForDialect(dbutil.Postgres)); got != 12 {
		t.Fatalf("PostgreSQL must keep stock history schema revision 12, got %d", got)
	}
	if got := len(ForDialect(dbutil.SQLite)); got != 13 {
		t.Fatalf("SQLite must retain its history repair at revision 13, got %d", got)
	}
}
