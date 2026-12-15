package upgrades

import (
	"embed"

	"go.mau.fi/util/dbutil"
)

//go:embed *.sql
var rawUpgrades embed.FS

var (
	postgresTable = dbutil.BuildUpgradeTable().WithFS(rawUpgrades).Finish()
	sqliteTable   = dbutil.BuildUpgradeTable().
			WithFS(rawUpgrades).
			WithRaw(12, 13, 3, "Repair provably swapped SQLite history message IDs", dbutil.TxnModeOn, repairLegacyHistoryIDs).
			Finish()
)

// ForDialect leaves PostgreSQL on stock history schema revision 12.
// PostgreSQL installations that previously recorded compatible revision
// 13 still open unchanged: dbutil accepts newer compatible revisions.
func ForDialect(dialect dbutil.Dialect) dbutil.UpgradeTable {
	if dialect == dbutil.SQLite {
		return sqliteTable
	}
	return postgresTable
}
