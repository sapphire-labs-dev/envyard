package runtime

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// The target starts listening only after the first request arrives: the proxy must retry, not answer 502.
func TestProxyRetriesRefusedConnections(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // nothing listens yet

	p, _ := NewProxy("http://" + addr)
	front := httptest.NewServer(p.Handler())
	defer front.Close()

	go func() {
		time.Sleep(500 * time.Millisecond)
		l2, err := net.Listen("tcp", addr)
		if err != nil {
			t.Error(err)
			return
		}
		_ = http.Serve(l2, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, `{"ok":true}`) }))
	}()

	resp, err := http.Post(front.URL+"/orders", "application/json", strings.NewReader(`{"sku":"A"}`))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || string(b) != `{"ok":true}` {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
	if len(p.records) != 1 || p.records[0].RequestBody != `{"sku":"A"}` || p.records[0].Status != 200 {
		t.Fatalf("records = %+v", p.records)
	}
}

func TestProxyStubs(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "real") }))
	defer backend.Close()
	p, _ := NewProxy(backend.URL)
	p.stubs = []agentapi.Stub{{Method: "POST", Path: "/payments", Status: 201, Body: []byte(`{"status":"DECLINED"}`)}}
	front := httptest.NewServer(p.Handler())
	defer front.Close()

	resp, _ := http.Post(front.URL+"/payments?x=1", "application/json", strings.NewReader(`{}`))
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 201 || string(b) != `{"status":"DECLINED"}` {
		t.Fatalf("stub: %d %s", resp.StatusCode, b)
	}
	resp, _ = http.Get(front.URL + "/payments")
	b, _ = io.ReadAll(resp.Body)
	if string(b) != "real" {
		t.Fatalf("GET should be forwarded, got %s", b)
	}
	if len(p.records) != 2 {
		t.Fatalf("both requests must be recorded: %+v", p.records)
	}
}

// Java's HttpClient tries "Upgrade: h2c" on the first request; the target must see a plain HTTP/1.1 request.
func TestProxyDropsH2CUpgrade(t *testing.T) {
	var got http.Header
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		io.WriteString(w, "ok")
	}))
	defer backend.Close()
	p, _ := NewProxy(backend.URL)
	front := httptest.NewServer(p.Handler())
	defer front.Close()

	req, _ := http.NewRequest("POST", front.URL+"/payments", strings.NewReader(`{}`))
	req.Header.Set("Connection", "Upgrade, HTTP2-Settings")
	req.Header.Set("Upgrade", "h2c")
	req.Header.Set("HTTP2-Settings", "AAEAAEAAAAIAAAABAAMAAABkAAQBAAAAAAUAAEAA")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if got.Get("Upgrade") != "" || got.Get("HTTP2-Settings") != "" {
		t.Fatalf("upgrade leaked to the target: %v", got)
	}
}

func TestRetryableDialErrors(t *testing.T) {
	// a black-holed address times out
	_, err := (&net.Dialer{Timeout: 50 * time.Millisecond}).Dial("tcp", "10.255.255.1:9")
	if err == nil {
		t.Skip("unexpectedly reachable")
	}
	if !retryable(err) {
		t.Errorf("dial timeout should be retried: %v", err)
	}
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	if _, err := net.Dial("tcp", addr); err == nil || !retryable(err) {
		t.Errorf("refused should be retried: %v", err)
	}
}

func TestProxyHeaders(t *testing.T) {
	p, err := NewProxy("http://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	p.stubs = []agentapi.Stub{{Method: "GET", Path: "/x", Status: 200, Headers: map[string]string{"X-Id": "7"}}}
	r := httptest.NewRequest(http.MethodGet, "/x", nil)
	r.Header.Add("X-Tenant", "a")
	r.Header.Add("X-Tenant", "b")
	w := httptest.NewRecorder()
	p.Handler().ServeHTTP(w, r)
	if w.Header().Get("X-Id") != "7" {
		t.Errorf("stub headers = %v", w.Header())
	}
	if got := p.records[0].RequestHeaders["X-Tenant"]; got != "a, b" {
		t.Errorf("recorded %q", got)
	}
}

func TestProxyRefusesWhatItCannotKeep(t *testing.T) {
	var sizes []int64
	back := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		sizes = append(sizes, n)
	}))
	defer back.Close()
	p, err := NewProxy(back.URL)
	if err != nil {
		t.Fatal(err)
	}
	for size, want := range map[int]int{maxRequest: http.StatusOK, maxRequest + 1: http.StatusRequestEntityTooLarge} {
		w := httptest.NewRecorder()
		p.Handler().ServeHTTP(w, httptest.NewRequest("POST", "/files", strings.NewReader(strings.Repeat("x", size))))
		if w.Code != want {
			t.Errorf("%d bytes: %d", size, w.Code)
		}
	}
	if len(sizes) != 1 || sizes[0] != maxRequest {
		t.Errorf("the service got %v", sizes)
	}
}

func front(t *testing.T, h http.HandlerFunc) (*Proxy, string) {
	t.Helper()
	backend := httptest.NewServer(h)
	p, _ := NewProxy(backend.URL)
	f := httptest.NewServer(p.Handler())
	t.Cleanup(func() { f.CloseClientConnections(); f.Close(); backend.CloseClientConnections(); backend.Close() })
	return p, f.URL
}

func TestProxyStreamsEvents(t *testing.T) {
	p, url := front(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		io.WriteString(w, "data: 1\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(url + "/events")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b := make([]byte, 7)
	if _, err := io.ReadFull(resp.Body, b); err != nil || string(b) != "data: 1" {
		t.Fatalf("got %q, %v", b, err)
	}
	if p.records[0].Status != 200 {
		t.Errorf("record = %+v", p.records[0])
	}
}

func TestProxyCarriesWebSockets(t *testing.T) {
	p, url := front(t, func(w http.ResponseWriter, r *http.Request) {
		c, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(5 * time.Second))
		rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
		rw.Flush()
		b := make([]byte, 4)
		io.ReadFull(rw, b)
		rw.WriteString("re:" + string(b))
		rw.Flush()
	})
	c, err := net.Dial("tcp", strings.TrimPrefix(url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	io.WriteString(c, "GET /ws HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, nil)
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("%+v, %v", resp, err)
	}
	io.WriteString(c, "ping")
	b := make([]byte, 7)
	if _, err := io.ReadFull(br, b); err != nil || string(b) != "re:ping" {
		t.Fatalf("got %q, %v", b, err)
	}
	if p.records[0].Status != http.StatusSwitchingProtocols {
		t.Errorf("record = %+v", p.records[0])
	}
}

// A compressed answer goes through as it is, and is recorded as text.
func TestProxyRecordsCompressedBodies(t *testing.T) {
	var zipped bytes.Buffer
	z := gzip.NewWriter(&zipped)
	_, _ = z.Write([]byte(`{"a":1}`))
	_ = z.Close()
	p, url := front(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(zipped.Bytes())
	})
	req, _ := http.NewRequest("GET", url+"/x", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got, _ := io.ReadAll(resp.Body); !bytes.Equal(got, zipped.Bytes()) {
		t.Error("the caller gets other bytes")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.records) != 1 || p.records[0].ResponseBody != `{"a":1}` {
		t.Errorf("%+v", p.records)
	}
}

// What is not text is recorded in base64: JSON would lose its bytes.
func TestProxyKeepsBytes(t *testing.T) {
	bin := "\x00\xff\x01"
	p, url := front(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, bin) })
	p.stubs = []agentapi.Stub{{Method: "POST", Path: "/raw", Status: 200, Raw: []byte(bin), Headers: map[string]string{"Content-Type": "application/x-protobuf"}}}
	for _, path := range []string{"/real", "/raw"} {
		resp, err := http.Post(url+path, "application/octet-stream", strings.NewReader(bin))
		if err != nil {
			t.Fatal(err)
		}
		if b, _ := io.ReadAll(resp.Body); string(b) != bin {
			t.Errorf("%s answered %q", path, b)
		}
	}
	for _, r := range p.records {
		if r.RequestBody != "base64:AP8B" || r.ResponseBody != "base64:AP8B" {
			t.Errorf("record = %+v", r)
		}
	}
	if got := truncate([]byte(strings.Repeat("a", maxBody-1) + "é")); len(got) != maxBody-1 {
		t.Errorf("a cut character: %d bytes, %q", len(got), got[:20])
	}
}
