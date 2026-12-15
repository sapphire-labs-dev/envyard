package runtime

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// redisConn speaks the protocol of Redis (RESP2): the few commands that the agent needs are not worth a library.
type redisConn struct {
	net.Conn
	r *bufio.Reader
}

// redisError is what Redis answered, as opposed to a problem of the connection.
type redisError string

func (e redisError) Error() string { return string(e) }

func redisDial(ctx context.Context, addr string) (*redisConn, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	return &redisConn{Conn: c, r: bufio.NewReader(c)}, nil
}

// do runs a command. The answer is a string, an int64, a []any of them, or nil.
func (c *redisConn) do(args ...string) (any, error) {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := io.WriteString(c, b.String()); err != nil {
		return nil, err
	}
	v, err := c.read()
	if err == nil {
		if e, bad := v.(redisError); bad {
			return nil, e
		}
	}
	return v, err
}

// read reads an answer. An error of Redis is a value, since one may be inside a list.
func (c *redisConn) read() (any, error) {
	line, err := c.r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if line == "" {
		return nil, errors.New("empty answer of Redis")
	}
	kind, rest := line[0], line[1:]
	switch kind {
	case '+':
		return rest, nil
	case '-':
		return redisError(rest), nil
	}
	n, err := strconv.ParseInt(rest, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("unexpected answer of Redis: %q", line)
	}
	switch {
	case kind == ':':
		return n, nil
	case n < 0:
		return nil, nil
	case kind == '$':
		b := make([]byte, n+2)
		_, err := io.ReadFull(c.r, b)
		return string(b[:max(len(b)-2, 0)]), err
	case kind == '*':
		out := make([]any, 0, min(n, 1024))
		for range n {
			v, err := c.read()
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	}
	return nil, fmt.Errorf("unexpected answer of Redis: %q", line)
}

// keys are the names that match a pattern, sorted, up to a limit.
func (c *redisConn) keys(pattern string, limit int) ([]string, error) {
	var out []string
	cursor := "0"
	for {
		v, err := c.do("SCAN", cursor, "MATCH", pattern, "COUNT", "500")
		if err != nil {
			return nil, err
		}
		page, _ := v.([]any)
		if len(page) != 2 {
			return nil, errors.New("unexpected answer of Redis to SCAN")
		}
		for _, k := range texts(page[1]) { // SCAN may repeat a key
			if !slices.Contains(out, k) {
				out = append(out, k)
			}
		}
		if cursor, _ = page[0].(string); cursor == "0" || cursor == "" || len(out) >= limit {
			slices.Sort(out)
			return out[:min(len(out), limit)], nil
		}
	}
}

func texts(v any) []string {
	list, _ := v.([]any)
	out := []string{}
	for _, e := range list {
		if s, ok := e.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// get reads a key; false when it is gone.
func (c *redisConn) get(name string) (agentapi.RedisKey, bool, error) {
	k := agentapi.RedisKey{Name: name}
	kind, err := c.do("TYPE", name)
	if err != nil {
		return k, false, err
	}
	ttl, err := c.do("PTTL", name)
	if err != nil {
		return k, false, err
	}
	k.Type, _ = kind.(string)
	k.TTLMS, _ = ttl.(int64)
	if k.Type == "none" || k.TTLMS == -2 {
		return k, false, nil
	}
	var v any
	switch k.Type {
	case "string":
		v, err = c.do("GET", name)
		k.Value = v
	case "list":
		v, err = c.do("LRANGE", name, "0", "-1")
		k.Value = texts(v)
	case "set":
		v, err = c.do("SMEMBERS", name)
		members := texts(v)
		slices.Sort(members)
		k.Value = members
	case "zset":
		v, err = c.do("ZRANGE", name, "0", "-1")
		k.Value = texts(v)
	case "hash":
		v, err = c.do("HGETALL", name)
		fields, pairs := map[string]string{}, texts(v)
		for i := 0; i+1 < len(pairs); i += 2 {
			fields[pairs[i]] = pairs[i+1]
		}
		k.Value = fields
	}
	return k, true, err
}

func (a *Agent) handleRedis(w http.ResponseWriter, r *http.Request) {
	var req agentapi.RedisRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	res, err := redisCall(r.Context(), req)
	if err != nil {
		fail(w, http.StatusBadRequest, fmt.Errorf("redis: %w", err))
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func redisCall(ctx context.Context, req agentapi.RedisRequest) (agentapi.RedisResult, error) {
	var res agentapi.RedisResult
	c, err := redisDial(ctx, req.Addr)
	if err != nil {
		return res, err
	}
	defer c.Close()
	if len(req.Args) > 0 {
		_, err := c.do(req.Args...)
		return res, err
	}
	names, err := c.keys(req.Pattern, agentapi.MaxRedisKeys)
	if err != nil {
		return res, err
	}
	for _, n := range names {
		k, there, err := c.get(n)
		if err != nil {
			return res, err
		}
		if there {
			res.Keys = append(res.Keys, k)
		}
	}
	if len(res.Keys) == 0 {
		res.Others, err = c.keys("*", 10)
	}
	return res, err
}

func flushRedis(ctx context.Context, addr string) error {
	c, err := redisDial(ctx, addr)
	if err != nil {
		return err
	}
	defer c.Close()
	_, err = c.do("FLUSHALL")
	return err
}
