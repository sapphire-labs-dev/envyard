package runtime

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
)

func (a *Agent) handleStubs(w http.ResponseWriter, r *http.Request) {
	var req StubsRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	if req.Stubs == nil {
		req.Stubs = []Stub{}
	}
	b, _ := json.Marshal(req.Stubs)
	hreq, _ := http.NewRequestWithContext(r.Context(), http.MethodPut,
		fmt.Sprintf("http://%s:%d/stubs", req.Service, AdminPort), strings.NewReader(string(b)))
	resp, err := a.http.Do(hreq)
	if err != nil {
		fail(w, http.StatusBadGateway, fmt.Errorf("proxy of %s (is it deployed?): %w", req.Service, err))
		return
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		fail(w, http.StatusBadGateway, fmt.Errorf("proxy of %s: %s", req.Service, resp.Status))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) handleSQL(w http.ResponseWriter, r *http.Request) {
	var req SQLRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if strings.HasPrefix(req.URL, mysqlScheme) {
		res, err := mysqlRun(ctx, req)
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
		return
	}
	conn, err := sqlConnect(ctx, req.URL)
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	defer conn.Close(context.Background())

	crate := strings.HasPrefix(req.URL, crateScheme)
	if req.Script {
		if _, err := conn.PgConn().Exec(ctx, req.SQL).ReadAll(); err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, SQLResult{})
		return
	}
	if !req.Query {
		tag, err := conn.Exec(ctx, req.SQL)
		if err == nil && crate {
			err = crateRefresh(ctx, conn)
		}
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, SQLResult{Affected: tag.RowsAffected()})
		return
	}
	if crate {
		_ = crateRefresh(ctx, conn) // a table may be gone in between, and who asks tries again
	}
	rows, err := conn.Query(ctx, req.SQL)
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	defer rows.Close()
	res := SQLResult{Rows: []map[string]any{}}
	fields := rows.FieldDescriptions()
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		row := map[string]any{}
		for i, f := range fields {
			row[f.Name] = jsonValue(vals[i])
		}
		res.Rows = append(res.Rows, row)
	}
	if err := rows.Err(); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// jsonValue turns driver values into what the .flowyard compares: numerics become numbers, times strings.
func jsonValue(v any) any {
	switch t := v.(type) {
	case time.Time:
		return t.Format(time.RFC3339Nano)
	case [16]byte: // uuid
		return fmt.Sprintf("%x-%x-%x-%x-%x", t[0:4], t[4:6], t[6:8], t[8:10], t[10:16])
	case json.Marshaler:
		b, err := t.MarshalJSON()
		if err != nil {
			return fmt.Sprint(v)
		}
		var out any
		dec := json.NewDecoder(strings.NewReader(string(b)))
		dec.UseNumber()
		if dec.Decode(&out) != nil {
			return string(b)
		}
		return out
	}
	return v
}

// keepTables survive a reset: they record which schema migrations ran.
var keepTables = []string{"flyway_schema_history", "databasechangelog", "databasechangeloglock", "schema_migrations"}

func (a *Agent) handleReset(w http.ResponseWriter, r *http.Request) {
	var req ResetRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	// first the messages that wait: nobody should write to a database that was just emptied
	if len(req.RabbitMQ) > 0 {
		if err := a.rabbitPurge(req.RabbitMQ); err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("reset rabbitmq: %w", err))
			return
		}
	}
	if req.SQS {
		if err := a.sqsPurge(ctx); err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("reset sqs: %w", err))
			return
		}
	}
	for _, u := range req.Databases {
		name, empty := "postgres", truncateAll
		switch {
		case strings.HasPrefix(u, mysqlScheme):
			name, empty = "mysql", mysqlTruncateAll
		case strings.HasPrefix(u, mongoScheme):
			name, empty = "mongodb", mongoDeleteAll
		case strings.HasPrefix(u, crateScheme):
			name, empty = "cratedb", crateDeleteAll
		}
		if err := empty(ctx, u); err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("reset %s: %w", name, err))
			return
		}
	}
	if req.S3 {
		cl, err := a.s3()
		if err == nil {
			err = emptyBuckets(ctx, cl)
		}
		if err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("reset s3: %w", err))
			return
		}
	}
	if req.Consul != nil {
		if err := a.consulReset(ctx, req.Consul.KV); err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("reset: %w", err))
			return
		}
	}
	if req.Redis != "" {
		if err := flushRedis(ctx, req.Redis); err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("reset redis: %w", err))
			return
		}
	}
	if req.Kafka && len(a.Kafka) > 0 {
		a.resetMu.Lock()
		defer a.resetMu.Unlock()
		if err := a.waitNoLag(ctx); err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("reset kafka: %w", err))
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func truncateAll(ctx context.Context, url string) error {
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	rows, err := conn.Query(ctx, `SELECT format('%I.%I', schemaname, tablename) FROM pg_tables
		WHERE schemaname NOT IN ('pg_catalog', 'information_schema') AND NOT (tablename = ANY($1))`, keepTables)
	if err != nil {
		return err
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(tables) == 0 {
		return err
	}
	_, err = conn.Exec(ctx, "TRUNCATE "+strings.Join(tables, ", ")+" RESTART IDENTITY CASCADE")
	return err
}

func flushRedis(ctx context.Context, addr string) error {
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.Write([]byte("*1\r\n$8\r\nFLUSHALL\r\n")); err != nil {
		return err
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		return err
	}
	if !strings.HasPrefix(line, "+OK") {
		return fmt.Errorf("FLUSHALL: %s", strings.TrimSpace(line))
	}
	return nil
}

// waitNoLag waits until every consumer group has consumed everything it is going to (see lagTracker): messages
// of the previous scenario must not leak into the next one. Groups are kept (deleting them would fail while services are connected).
func (a *Agent) waitNoLag(ctx context.Context) error {
	cl, err := a.client()
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	for {
		listed, err := adm.ListGroups(ctx)
		if err != nil {
			return err
		}
		lags, err := adm.Lag(ctx, listed.Groups()...)
		if err != nil {
			return err
		}
		behind := a.lag.behind(lagParts(lags), time.Now())
		if len(behind) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("consumer groups still behind: %s", strings.Join(behind, ", "))
		case <-time.After(300 * time.Millisecond):
		}
	}
}
