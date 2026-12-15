package runtime

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
)

// crateScheme marks the URLs of CrateDB, which talks as PostgreSQL does but shows what was written only after a refresh,
// and has no transactions and no TRUNCATE.
const crateScheme = "crate://"

func sqlConnect(ctx context.Context, url string) (*pgx.Conn, error) {
	if rest, ok := strings.CutPrefix(url, crateScheme); ok {
		url = "postgres://" + rest
	}
	return pgx.Connect(ctx, url)
}

// crateTables lists the tables of the services, quoted.
func crateTables(ctx context.Context, conn *pgx.Conn) ([]string, error) {
	rows, err := conn.Query(ctx, `SELECT table_schema, table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE'
		AND table_schema NOT IN ('sys', 'information_schema', 'pg_catalog', 'blob')`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var schema, table string
		err := row.Scan(&schema, &table)
		return pgx.Identifier{schema, table}.Sanitize(), err
	})
}

// crateRefresh makes what was written visible to everyone.
func crateRefresh(ctx context.Context, conn *pgx.Conn) error {
	tables, err := crateTables(ctx, conn)
	if err != nil || len(tables) == 0 {
		return err
	}
	_, err = conn.Exec(ctx, "REFRESH TABLE "+strings.Join(tables, ", "))
	return err
}

func crateDeleteAll(ctx context.Context, url string, keep []string) error {
	conn, err := sqlConnect(ctx, url)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if err := crateRefresh(ctx, conn); err != nil { // a DELETE only finds the rows that are visible
		return err
	}
	tables, err := crateTables(ctx, conn)
	if err != nil {
		return err
	}
	for _, t := range except(tables, keep) {
		if keepsMigrations(t) {
			continue
		}
		if _, err := conn.Exec(ctx, "DELETE FROM "+t); err != nil {
			return err
		}
	}
	return crateRefresh(ctx, conn)
}

// keepsMigrations says whether a quoted table records which migrations ran.
func keepsMigrations(table string) bool {
	for _, k := range keepTables {
		if strings.HasSuffix(strings.ToLower(table), `."`+k+`"`) {
			return true
		}
	}
	return false
}
