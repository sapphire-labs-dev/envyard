package runtime

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

func TestProxyFaults(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "fine") }))
	defer target.Close()
	p, _ := NewProxy(target.URL)
	front, admin := httptest.NewServer(p.Handler()), httptest.NewServer(p.AdminHandler())
	defer front.Close()
	defer admin.Close()
	put := func(what string, v any) {
		t.Helper()
		b, _ := json.Marshal(v)
		req, _ := http.NewRequest(http.MethodPut, admin.URL+"/"+what, strings.NewReader(string(b)))
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusNoContent {
			t.Fatal(resp, err)
		}
	}
	get := func() (int, string, error) {
		resp, err := http.Get(front.URL + "/x")
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b), nil
	}

	put("stubs", []agentapi.Stub{{Method: "GET", Path: "/x", Status: 200, Body: json.RawMessage(`"mock"`)}})
	put("fault", agentapi.Fault{DelayMS: 80, Status: 503, Body: json.RawMessage(`{"e":1}`)})
	start := time.Now()
	if code, body, err := get(); code != 503 || body != `{"e":1}` || err != nil || time.Since(start) < 80*time.Millisecond {
		t.Errorf("%d %s %v after %s", code, body, err, time.Since(start))
	}
	put("fault", agentapi.Fault{Unreachable: true})
	if _, _, err := get(); err == nil {
		t.Error("the connection is cut")
	}
	put("fault", agentapi.Fault{DelayMS: 30})
	if code, body, _ := get(); code != 200 || body != `"mock"` {
		t.Errorf("%d %s", code, body)
	}
	put("fault", agentapi.Fault{})
	put("stubs", []agentapi.Stub{})
	if _, body, _ := get(); body != "fine" {
		t.Error(body)
	}

	resp, err := http.Get(admin.URL + "/activity")
	if err != nil {
		t.Fatal(err)
	}
	var now agentapi.ProxyActivity
	if err := json.NewDecoder(resp.Body).Decode(&now); err != nil || now.Open != 0 || now.Seen < 4 {
		t.Errorf("%+v %v", now, err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.records[0].Status != 503 || !p.records[0].Stubbed || p.records[1].Error != "unreachable (Fault)" {
		t.Errorf("records = %+v", p.records)
	}
}

func TestRedisProtocol(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	answers := map[string]string{
		"SET k a b":                 "+OK\r\n",
		"BAD":                       "-ERR unknown command\r\n",
		"SCAN 0 MATCH k* COUNT 500": "*2\r\n$1\r\n7\r\n*1\r\n$2\r\nk2\r\n",
		"SCAN 7 MATCH k* COUNT 500": "*2\r\n$1\r\n0\r\n*3\r\n$2\r\nk2\r\n$2\r\nk1\r\n$2\r\nk3\r\n",
		"TYPE k1":                   "+string\r\n",
		"PTTL k1":                   ":1500\r\n",
		"GET k1":                    "$6\r\na\r\nb c\r\n",
		"TYPE k2":                   "+hash\r\n",
		"PTTL k2":                   ":-1\r\n",
		"HGETALL k2":                "*2\r\n$1\r\nf\r\n$0\r\n\r\n",
		"TYPE k3":                   "+none\r\n", // it ended in between
		"PTTL k3":                   ":-2\r\n",
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				conn := &redisConn{Conn: c, r: bufio.NewReader(c)}
				for {
					v, err := conn.read()
					if err != nil {
						return
					}
					_, _ = io.WriteString(c, answers[strings.Join(texts(v), " ")])
				}
			}()
		}
	}()
	addr := l.Addr().String()
	if _, err := redisCall(t.Context(), agentapi.RedisRequest{Addr: addr, Args: []string{"SET", "k", "a b"}}); err != nil {
		t.Error(err)
	}
	if _, err := redisCall(t.Context(), agentapi.RedisRequest{Addr: addr, Args: []string{"BAD"}}); err == nil || err.Error() != "ERR unknown command" {
		t.Error(err)
	}
	res, err := redisCall(t.Context(), agentapi.RedisRequest{Addr: addr, Pattern: "k*"})
	if err != nil || len(res.Keys) != 2 {
		t.Fatalf("%+v %v", res, err)
	}
	if k := res.Keys[0]; k.Name != "k1" || k.TTLMS != 1500 || k.Value != "a\r\nb c" {
		t.Errorf("%+v", k)
	}
	if k := res.Keys[1]; k.TTLMS != -1 || fmt.Sprint(k.Value) != "map[f:]" {
		t.Errorf("%+v", k)
	}
}
