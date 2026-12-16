package runtime

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

const (
	maxBody     = 1 << 20  // bodies kept per record
	maxRequest  = 16 << 20 // the proxy keeps a request in memory
	maxResponse = 16 << 20 // of the trigger of a scenario
	maxRecords  = 2000
)

// Proxy forwards every request to Target and records it.
type Proxy struct {
	Target *url.URL
	// Keep chooses the requests to record; nil: all.
	Keep func(r *http.Request, body []byte) bool

	mu      sync.Mutex
	seq     int64
	records []agentapi.Record
	stubs   []agentapi.Stub
	fault   agentapi.Fault

	open atomic.Int64 // requests without a response yet
}

// NewProxy builds a proxy for target (e.g. http://orders-real:8080).
func NewProxy(target string) (*Proxy, error) {
	u, err := url.Parse(target)
	if err != nil {
		return nil, err
	}
	return &Proxy{Target: u}, nil
}

type recordKey struct{}

// Handler is the traffic side.
func (p *Proxy) Handler() http.Handler {
	rp := httputil.NewSingleHostReverseProxy(p.Target)
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = retryDial(10 * time.Second)
	rp.Transport = tr
	rp.ModifyResponse = func(resp *http.Response) error {
		rec, _ := resp.Request.Context().Value(recordKey{}).(*agentapi.Record)
		if rec == nil {
			return nil
		}
		if endless(resp) { // it goes through as it comes
			rec.Status = resp.StatusCode
			p.add(*rec)
			return nil
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return err
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		rec.Status = resp.StatusCode
		rec.ResponseBody = truncate(readable(body, resp.Header))
		p.add(*rec)
		return nil
	}
	rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		if rec, _ := r.Context().Value(recordKey{}).(*agentapi.Record); rec != nil {
			rec.Status, rec.Error = http.StatusBadGateway, err.Error()
			p.add(*rec)
		}
		log.Printf("proxy error %s %s: %v", r.Method, r.URL.Path, err)
		w.WriteHeader(http.StatusBadGateway)
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.open.Add(1)
		defer p.open.Add(-1)
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequest))
		if err != nil { // a part of it would reach the service as if it were all
			code := http.StatusBadRequest
			if tooBig := new(http.MaxBytesError); errors.As(err, &tooBig) {
				code = http.StatusRequestEntityTooLarge
			}
			log.Printf("proxy error %s %s: %v", r.Method, r.URL.Path, err)
			http.Error(w, fmt.Sprintf("envyard proxy: %v (the limit is %d MB)", err, maxRequest>>20), code)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
		host, _, _ := net.SplitHostPort(r.RemoteAddr)
		plain := readable(body, r.Header)
		rec := &agentapi.Record{
			Time:        time.Now(),
			Method:      r.Method,
			Path:        r.URL.RequestURI(),
			RemoteIP:    host,
			RequestBody: truncate(plain),
			RequestCut:  len(plain) > maxBody,

			RequestHeaders: flatten(r.Header),
		}
		dropH2CUpgrade(r.Header)
		if p.Keep != nil && !p.Keep(r, body) {
			rp.ServeHTTP(w, r)
			return
		}
		if p.fails(w, r, rec) {
			return
		}
		if st, ok := p.stubFor(r); ok {
			p.answer(w, rec, st.Status, st.Headers, agentapi.Content(st.Body, st.Raw))
			return
		}
		rp.ServeHTTP(w, r.WithContext(contextWith(r, rec)))
	})
}

// answer is for what does not get to the service.
func (p *Proxy) answer(w http.ResponseWriter, rec *agentapi.Record, status int, headers map[string]string, body []byte) {
	rec.Status, rec.ResponseBody, rec.Stubbed = status, truncate(body), true
	p.add(*rec)
	if len(body) > 0 {
		w.Header().Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		w.Header().Set(k, v)
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// fails does what the fault says, and returns whether the request ends there.
func (p *Proxy) fails(w http.ResponseWriter, r *http.Request, rec *agentapi.Record) bool {
	p.mu.Lock()
	f := p.fault
	p.mu.Unlock()
	if f.DelayMS > 0 {
		select {
		case <-r.Context().Done(): // the caller gave up
			rec.Stubbed, rec.Error = true, "the caller did not wait for the response (Fault)"
			p.add(*rec)
			return true
		case <-time.After(time.Duration(f.DelayMS) * time.Millisecond):
		}
	}
	if f.Unreachable {
		rec.Stubbed, rec.Error = true, "unreachable (Fault)"
		p.add(*rec)
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			if tcp, ok := conn.(*net.TCPConn); ok {
				_ = tcp.SetLinger(0) // the caller gets a reset
			}
			_ = conn.Close()
			return true
		}
		panic(http.ErrAbortHandler)
	}
	if f.Status > 0 {
		p.answer(w, rec, f.Status, f.Headers, agentapi.Content(f.Body, f.Raw))
		return true
	}
	return false
}

// endless tells the responses that do not end by themselves: WebSockets and server-sent events.
func endless(resp *http.Response) bool {
	kind, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	return resp.StatusCode == http.StatusSwitchingProtocols || kind == "text/event-stream"
}

// AdminHandler serves GET/DELETE /records, GET /activity, PUT /stubs, PUT /fault and GET /health.
func (p *Proxy) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /records", func(w http.ResponseWriter, r *http.Request) {
		since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
		p.mu.Lock()
		out := make([]agentapi.Record, 0, len(p.records))
		for _, rec := range p.records {
			if rec.Seq > since {
				out = append(out, rec)
			}
		}
		p.mu.Unlock()
		writeJSON(w, http.StatusOK, out)
	})
	mux.HandleFunc("PUT /stubs", func(w http.ResponseWriter, r *http.Request) {
		var stubs []agentapi.Stub
		if err := json.NewDecoder(r.Body).Decode(&stubs); err != nil {
			writeJSON(w, http.StatusBadRequest, agentapi.ErrorBody{Error: err.Error()})
			return
		}
		p.mu.Lock()
		p.stubs = stubs
		p.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("PUT /fault", func(w http.ResponseWriter, r *http.Request) {
		var f agentapi.Fault
		if err := json.NewDecoder(r.Body).Decode(&f); err != nil {
			writeJSON(w, http.StatusBadRequest, agentapi.ErrorBody{Error: err.Error()})
			return
		}
		p.mu.Lock()
		p.fault = f
		p.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /activity", func(w http.ResponseWriter, _ *http.Request) {
		p.mu.Lock()
		seen := p.seq
		p.mu.Unlock()
		writeJSON(w, http.StatusOK, agentapi.ProxyActivity{Open: p.open.Load(), Seen: seen})
	})
	mux.HandleFunc("DELETE /records", func(w http.ResponseWriter, _ *http.Request) {
		p.mu.Lock()
		p.records = nil
		p.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

// stubFor returns the last stub matching the request (later Mock lines win).
func (p *Proxy) stubFor(r *http.Request) (agentapi.Stub, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := len(p.stubs) - 1; i >= 0; i-- {
		st := p.stubs[i]
		if st.Method == r.Method && agentapi.PathMatches(st.Path, r.URL.RequestURI()) {
			return st, true
		}
	}
	return agentapi.Stub{}, false
}

func (p *Proxy) add(rec agentapi.Record) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq++
	rec.Seq = p.seq
	p.records = append(p.records, rec)
	if len(p.records) > maxRecords {
		p.records = p.records[len(p.records)-maxRecords:]
	}
}

// flatten joins repeated headers with ", ", as HTTP allows.
func flatten(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, v := range h {
		out[k] = strings.Join(v, ", ")
	}
	return out
}

// dropH2CUpgrade removes a cleartext HTTP/2 upgrade attempt (Java's HttpClient sends one on the first
// request). A proxy cannot pass it on: it would forward "Upgrade: h2c" without its HTTP2-Settings header,
// which servers like Jetty reject with 400. Without it, both sides simply speak HTTP/1.1.
func dropH2CUpgrade(h http.Header) {
	if !strings.EqualFold(strings.TrimSpace(h.Get("Upgrade")), "h2c") {
		return
	}
	h.Del("Upgrade")
	h.Del("HTTP2-Settings")
	var keep []string
	for _, v := range h.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			tok = strings.TrimSpace(tok)
			if tok != "" && !strings.EqualFold(tok, "Upgrade") && !strings.EqualFold(tok, "HTTP2-Settings") {
				keep = append(keep, tok)
			}
		}
	}
	h.Del("Connection")
	if len(keep) > 0 {
		h.Set("Connection", strings.Join(keep, ", "))
	}
}

// retryDial retries connections that could not be opened: right after a rollout the Service may still
// route to a pod that is gone (the dial times out) or not listening yet (refused). Nothing was sent, so
// retrying is safe. Each attempt is short: inside the cluster a healthy connection opens in milliseconds.
func retryDial(window time.Duration) func(ctx context.Context, network, addr string) (net.Conn, error) {
	d := &net.Dialer{Timeout: time.Second, KeepAlive: 30 * time.Second}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		deadline := time.Now().Add(window)
		wait := 100 * time.Millisecond
		for {
			c, err := d.DialContext(ctx, network, addr)
			if err == nil || !retryable(err) || time.Now().After(deadline) {
				return c, err
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
			}
			wait = min(wait*2, time.Second)
		}
	}
}

// retryable: the connection was refused or did not open in time (not a timeout of the whole request).
func retryable(err error) bool {
	var ne net.Error
	return isRefused(err) || (errors.As(err, &ne) && ne.Timeout())
}

// readable is a body as the service means it, for the record: the one that goes through stays compressed. It stops just
// after maxBody, whatever it grows to.
func readable(body []byte, h http.Header) []byte {
	if !strings.EqualFold(h.Get("Content-Encoding"), "gzip") {
		return body
	}
	r, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return body
	}
	out, err := io.ReadAll(io.LimitReader(r, maxBody+1))
	if err != nil {
		return body
	}
	return out
}

func truncate(b []byte) string {
	if len(b) > maxBody {
		b = b[:maxBody]
		for range utf8.UTFMax { // not in the middle of a character
			if r, n := utf8.DecodeLastRune(b); r != utf8.RuneError || n != 1 {
				break
			}
			b = b[:len(b)-1]
		}
	}
	return headerText(b)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
