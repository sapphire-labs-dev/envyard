package runtime

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

func (a *Agent) handleStubs(w http.ResponseWriter, r *http.Request) {
	var req agentapi.StubsRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	if req.Stubs == nil {
		req.Stubs = []agentapi.Stub{}
	}
	b, _ := json.Marshal(req.Stubs)
	hreq, _ := http.NewRequestWithContext(r.Context(), http.MethodPut,
		fmt.Sprintf("http://%s:%d/stubs", req.Service, agentapi.AdminPort), strings.NewReader(string(b)))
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
	var req agentapi.SQLRequest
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
		writeJSON(w, http.StatusOK, agentapi.SQLResult{})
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
		writeJSON(w, http.StatusOK, agentapi.SQLResult{Affected: tag.RowsAffected()})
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
	res := agentapi.SQLResult{Rows: []map[string]any{}}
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
	var req agentapi.ResetRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	a.resetMu.Lock()
	defer a.resetMu.Unlock()
	for _, steps := range [][]resetStep{a.resetMessages(req), a.resetData(req)} {
		ctx, cancel := context.WithTimeout(r.Context(), agentapi.ResetTimeout)
		defer cancel()
		for _, s := range steps {
			if err := s.run(ctx); err != nil {
				fail(w, http.StatusBadGateway, fmt.Errorf("reset %s: %w", s.name, err))
				return
			}
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

type resetStep struct {
	name string
	run  func(context.Context) error
}

// resetMessages comes before resetData: a service that still has messages to read writes to its database. The queues
// are emptied again in the end, since what is read from Kafka may send messages to them.
func (a *Agent) resetMessages(req agentapi.ResetRequest) []resetStep {
	var queues []resetStep
	if len(req.RabbitMQ) > 0 {
		queues = append(queues, resetStep{"rabbitmq", func(context.Context) error { return a.rabbitPurge(req.RabbitMQ) }})
	}
	if req.SQS {
		queues = append(queues, resetStep{"sqs", a.sqsPurge})
	}
	if !req.Kafka || len(a.Kafka) == 0 {
		return queues
	}
	return slices.Concat(queues, []resetStep{{"kafka", a.waitNoLag}}, queues)
}

func (a *Agent) resetData(req agentapi.ResetRequest) []resetStep {
	var out []resetStep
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
		out = append(out, resetStep{name, func(ctx context.Context) error { return empty(ctx, u) }})
	}
	if req.S3 {
		out = append(out, resetStep{"s3", func(ctx context.Context) error {
			cl, err := a.s3()
			if err != nil {
				return err
			}
			return emptyBuckets(ctx, cl)
		}})
	}
	if req.Consul != nil {
		out = append(out, resetStep{"consul", func(ctx context.Context) error { return a.consulReset(ctx, req.Consul.KV) }})
	}
	if req.Redis != "" {
		out = append(out, resetStep{"redis", func(ctx context.Context) error { return flushRedis(ctx, req.Redis) }})
	}
	return out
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
	waited := false
	for {
		listed, err := adm.ListGroups(ctx)
		if err != nil {
			return err
		}
		lags, err := adm.Lag(ctx, listed.Groups()...)
		if err != nil {
			return err
		}
		parts := lagParts(lags)
		if waited { // most of the time there is nothing to wait for, or it goes away at once
			if parts, err = a.withMessages(ctx, parts); err != nil {
				return err
			}
		}
		waited = true
		behind := a.lag.behind(parts, time.Now())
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

// withMessages takes away the lag that has no message to read. Transactions leave it: the record that ends one has an
// offset, which most consumers do not commit, and so do the messages of one that was rolled back.
func (a *Agent) withMessages(ctx context.Context, parts []lagPart) ([]lagPart, error) {
	for i, p := range parts {
		if p.lag <= 0 || p.commit < 0 {
			continue
		}
		recs, err := a.read(ctx, p.topic, map[int32]span{p.partition: {p.commit, p.end}})
		if err != nil {
			return nil, err
		}
		if len(recs) == 0 {
			parts[i].lag = 0
		}
	}
	return parts, nil
}
