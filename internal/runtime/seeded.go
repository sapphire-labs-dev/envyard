package runtime

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// handleSeeded returns the tables that have rows: before any scenario, they are what the migrations put there.
func (a *Agent) handleSeeded(w http.ResponseWriter, r *http.Request) {
	var req agentapi.SeededRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), agentapi.ResetTimeout)
	defer cancel()
	out := agentapi.SeededResult{Tables: map[string][]string{}}
	for _, u := range req.Databases {
		tables, err := databaseOf(u).seeded(ctx, u)
		if err != nil {
			fail(w, http.StatusBadGateway, err)
			return
		}
		out.Tables[u] = tables
	}
	writeJSON(w, http.StatusOK, out)
}

// database is what a reset does to one, by the scheme of its URL.
type database struct {
	name   string
	empty  func(ctx context.Context, url string, keep []string) error // all but the tables to keep
	seeded func(ctx context.Context, url string) ([]string, error)
}

func databaseOf(url string) database {
	switch {
	case strings.HasPrefix(url, mysqlScheme):
		return database{"mysql", mysqlTruncateAll, mysqlSeeded}
	case strings.HasPrefix(url, mongoScheme):
		return database{"mongodb", mongoDeleteAll, mongoSeeded}
	case strings.HasPrefix(url, crateScheme):
		return database{"cratedb", crateDeleteAll, crateSeeded}
	}
	return database{"postgres", truncateAll, postgresSeeded}
}

// withRows are the tables for which any finds a row.
func withRows(tables []string, any func(table string) (bool, error)) ([]string, error) {
	out := []string{}
	for _, t := range tables {
		has, err := any(t)
		if err != nil {
			return nil, err
		}
		if has {
			out = append(out, t)
		}
	}
	return out, nil
}

func except(tables, keep []string) []string {
	return slices.DeleteFunc(slices.Clone(tables), func(t string) bool { return slices.Contains(keep, t) })
}

func postgresTables(ctx context.Context, conn *pgx.Conn) ([]string, error) {
	rows, err := conn.Query(ctx, `SELECT format('%I.%I', schemaname, tablename) FROM pg_tables
		WHERE schemaname NOT IN ('pg_catalog', 'information_schema') AND NOT (tablename = ANY($1))`, keepTables)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func postgresSeeded(ctx context.Context, url string) ([]string, error) {
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return nil, err
	}
	defer conn.Close(context.Background())
	tables, err := postgresTables(ctx, conn)
	if err != nil {
		return nil, err
	}
	return withRows(tables, func(t string) (has bool, err error) {
		err = conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM "+t+")").Scan(&has)
		return has, err
	})
}

func mysqlSeeded(ctx context.Context, url string) ([]string, error) {
	db, conn, err := mysqlConn(ctx, url)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	defer conn.Close()
	tables, err := mysqlTables(ctx, conn)
	if err != nil {
		return nil, err
	}
	return withRows(tables, func(t string) (has bool, err error) {
		err = conn.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM "+t+")").Scan(&has)
		return has, err
	})
}

func crateSeeded(ctx context.Context, url string) ([]string, error) {
	conn, err := sqlConnect(ctx, url)
	if err != nil {
		return nil, err
	}
	defer conn.Close(context.Background())
	if err := crateRefresh(ctx, conn); err != nil {
		return nil, err
	}
	tables, err := crateTables(ctx, conn)
	if err != nil {
		return nil, err
	}
	return withRows(tables, func(t string) (bool, error) {
		var n int64
		err := conn.QueryRow(ctx, "SELECT count(*) FROM "+t).Scan(&n)
		return n > 0, err
	})
}

func mongoSeeded(ctx context.Context, url string) ([]string, error) {
	db, err := mongoDB(url)
	if err != nil {
		return nil, err
	}
	defer func() { _ = db.Client().Disconnect(context.Background()) }()
	names, err := mongoCollections(ctx, db)
	if err != nil {
		return nil, err
	}
	return withRows(names, func(n string) (bool, error) {
		found, err := db.Collection(n).CountDocuments(ctx, bson.D{})
		return found > 0, err
	})
}

// emptyBut deletes the rows of some Postgres tables. TRUNCATE would also empty those to keep that refer to them.
func emptyBut(ctx context.Context, conn *pgx.Conn, tables []string) error {
	if _, err := conn.Exec(ctx, "SET session_replication_role = replica"); err != nil { // no checks of foreign keys
		return err
	}
	for _, t := range tables {
		if _, err := conn.Exec(ctx, "DELETE FROM "+t); err != nil {
			return err
		}
	}
	return nil
}
