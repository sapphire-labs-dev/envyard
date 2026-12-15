package runtime

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

const mysqlScheme = "mysql://"

// mysqlConn opens one connection for a mysql://user:pass@host:port/db URL. Close both.
func mysqlConn(ctx context.Context, rawURL string) (*sql.DB, *sql.Conn, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, nil, err
	}
	cfg := mysql.NewConfig()
	cfg.Net, cfg.Addr, cfg.DBName = "tcp", u.Host, strings.TrimPrefix(u.Path, "/")
	cfg.User = u.User.Username()
	cfg.Passwd, _ = u.User.Password()
	cfg.ParseTime = true       // like Postgres: times are RFC 3339
	cfg.MultiStatements = true // an 'executes' may have several statements
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, nil, err
	}
	db := sql.OpenDB(connector)
	conn, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	return db, conn, nil
}

func mysqlRun(ctx context.Context, req agentapi.SQLRequest) (agentapi.SQLResult, error) {
	var res agentapi.SQLResult
	db, conn, err := mysqlConn(ctx, req.URL)
	if err != nil {
		return res, err
	}
	defer db.Close()
	defer conn.Close()

	if !req.Query {
		r, err := conn.ExecContext(ctx, req.SQL)
		if err != nil {
			return res, err
		}
		res.Affected, err = r.RowsAffected()
		return res, err
	}
	rows, err := conn.QueryContext(ctx, req.SQL)
	if err != nil {
		return res, err
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return res, err
	}
	res.Rows = []map[string]any{}
	for rows.Next() {
		vals := make([]any, len(types))
		ptrs := make([]any, len(types))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return res, err
		}
		row := map[string]any{}
		for i, t := range types {
			row[t.Name()] = mysqlValue(t.DatabaseTypeName(), vals[i])
		}
		res.Rows = append(res.Rows, row)
	}
	return res, rows.Err()
}

// mysqlValue turns a driver value into what the .flowyard compares. The driver gives most types as text.
func mysqlValue(typ string, v any) any {
	switch t := v.(type) {
	case time.Time:
		return t.Format(time.RFC3339Nano)
	case []byte:
		switch {
		case typ == "JSON":
			if out, err := jsonmatch.Decode(string(t)); err == nil {
				return out
			}
		case typ == "DECIMAL", typ == "FLOAT", typ == "DOUBLE", strings.HasSuffix(typ, "INT"), typ == "YEAR":
			return json.Number(t)
		case typ == "BIT":
			n := uint64(0)
			for _, b := range t {
				n = n<<8 | uint64(b)
			}
			return n
		}
		return headerText(t) // binary columns: base64:...
	}
	return v
}

// mysqlTruncateAll empties every table, except those that record which migrations ran.
func mysqlTruncateAll(ctx context.Context, rawURL string, keep []string) error {
	db, conn, err := mysqlConn(ctx, rawURL)
	if err != nil {
		return err
	}
	defer db.Close()
	defer conn.Close()
	tables, err := mysqlTables(ctx, conn)
	if err != nil {
		return err
	}
	// the setting lasts for this connection only
	if _, err := conn.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS = 0"); err != nil {
		return err
	}
	for _, t := range except(tables, keep) {
		if _, err := conn.ExecContext(ctx, "TRUNCATE TABLE "+t); err != nil {
			return fmt.Errorf("%s: %w", t, err)
		}
	}
	return nil
}

// mysqlTables are those of the services, quoted.
func mysqlTables(ctx context.Context, conn *sql.Conn) ([]string, error) {
	rows, err := conn.QueryContext(ctx, `SELECT table_name FROM information_schema.tables
		WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if !keepTable(name) {
			tables = append(tables, "`"+strings.ReplaceAll(name, "`", "``")+"`")
		}
	}
	return tables, rows.Err()
}

// keepTable ignores case: Liquibase names its tables in capitals on MySQL.
func keepTable(name string) bool {
	for _, k := range keepTables {
		if strings.EqualFold(k, name) {
			return true
		}
	}
	return false
}
