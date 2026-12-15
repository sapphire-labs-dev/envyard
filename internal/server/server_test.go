package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/history"
)

var examples = filepath.ToSlash(mustAbs(filepath.Join("..", "..", "examples")))

func mustAbs(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		panic(err)
	}
	return abs
}

func write(t *testing.T, text string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "envyard-server.yaml")
	if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func serve(t *testing.T) (web *httptest.Server, ana string) {
	t.Helper()
	ana, hash := NewToken()
	_, other := NewToken()
	cfg, err := Load(write(t, fmt.Sprintf(`
teams:
  checkout: { workspace: %s/acme/envyard-workspace.yaml }
  prices: { workspace: %s/catalog/envyard-workspace.yaml }
users:
  ana: { token: "%s", teams: [checkout] }
  bob: { token: "%s", teams: ["*"] }
`, examples, examples, hash, other)))
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(cfg, "test")
	if err != nil {
		t.Fatal(err)
	}
	web = httptest.NewServer(s.Handler())
	t.Cleanup(web.Close)
	return web, ana
}

func TestOnlyThePeopleOfATeamGetIn(t *testing.T) {
	web, ana := serve(t)
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ask := func(method, path string, body string, header map[string]string) *http.Response {
		r, _ := http.NewRequest(method, web.URL+path, strings.NewReader(body))
		for k, v := range header {
			r.Header.Set(k, v)
		}
		resp, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp
	}
	bearer := map[string]string{"Authorization": "Bearer " + ana}
	for _, c := range []struct {
		path   string
		header map[string]string
		want   int
	}{
		{"/healthz", nil, 200},
		{"/", nil, 200},
		{"/t/checkout/", nil, 303},
		{"/t/checkout/api/info", nil, 401},
		{"/t/checkout/api/info", map[string]string{"Authorization": "Bearer " + ana + "x"}, 401},
		{"/t/checkout/api/info", map[string]string{"Cookie": cookieName + "=1"}, 401},
		{"/t/checkout/api/info", bearer, 200},
		{"/t/checkout/", bearer, 200},
		{"/t/prices/api/info", bearer, 403}, // another team
		{"/t/nobody/api/info", bearer, 403}, // says the same as one that exists
		{"/t/checkout/../prices/api/info", bearer, 307},
	} {
		if got := ask("GET", c.path, "", c.header).StatusCode; got != c.want {
			t.Errorf("%s: %d, want %d", c.path, got, c.want)
		}
	}

	form := map[string]string{"Content-Type": "application/x-www-form-urlencoded"}
	if got := ask("POST", "/login", "token=no", form).StatusCode; got != 401 {
		t.Errorf("a wrong token: %d", got)
	}
	in := ask("POST", "/login", url.Values{"token": {ana}}.Encode(), form)
	if len(in.Cookies()) != 1 || !in.Cookies()[0].HttpOnly || in.Cookies()[0].SameSite != http.SameSiteStrictMode {
		t.Fatalf("%d %v", in.StatusCode, in.Cookies())
	}
	cookie := cookieName + "=" + in.Cookies()[0].Value
	if got := ask("GET", "/t/checkout/api/info", "", map[string]string{"Cookie": cookie}).StatusCode; got != 200 {
		t.Errorf("with the cookie: %d", got)
	}
	// another site uses the browser of somebody who is logged in
	for _, h := range []map[string]string{{"Origin": "https://evil.example"}, {"Sec-Fetch-Site": "cross-site"}} {
		h["Cookie"], h["Content-Type"] = cookie, "application/json"
		if got := ask("POST", "/t/checkout/api/runs", `{"kind":"down"}`, h).StatusCode; got != 403 {
			t.Errorf("%v: %d", h, got)
		}
	}
	ask("POST", "/logout", "", map[string]string{"Cookie": cookie})
	if got := ask("GET", "/t/checkout/api/info", "", map[string]string{"Cookie": cookie}).StatusCode; got != 401 {
		t.Errorf("after the logout: %d", got)
	}
}

func TestConfig(t *testing.T) {
	_, hash := NewToken()
	ok := "teams:\n  a: { workspace: " + examples + "/acme/envyard-workspace.yaml }\nusers:\n  u: { token: \"" + hash + "\", teams: [a] }\n"
	if c, err := Load(write(t, ok)); err != nil || c.Listen != "127.0.0.1:7070" || c.Timeout != time.Hour {
		t.Fatalf("%+v %v", c, err)
	}
	for text, want := range map[string]string{
		"listen: 0.0.0.0:7070\n" + ok:                      "in the clear",
		"listen: :7070\n" + ok:                             "in the clear",
		"nothing: 1\n" + ok:                                "nothing not found",
		"memory: much\n" + ok:                              "invalid memory",
		"url: envyard\n" + ok:                              "url:",
		strings.Replace(ok, "teams: [a]", "teams: [b]", 1): "there is no team 'b'",
		strings.Replace(ok, hash, "envyard_abc", 1):        "not the token itself",
		strings.Replace(ok, "  a:", "  A_b:", 1):           "invalid name",
		strings.Replace(ok, "users:", "  b: { workspace: "+examples+"/acme/envyard-workspace.yaml }\nusers:", 1): "a copy of its own",
	} {
		if _, err := Load(write(t, text)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v", want, err)
		}
	}
	if _, err := Load(write(t, "listen: 0.0.0.0:7070\nplaintext: true\n"+ok)); err != nil {
		t.Error(err)
	}
}

// world is a cluster with some memory, where nothing is ever really deployed.
func world(total int64, teams ...string) (*rooms, func() string) {
	var mu sync.Mutex
	var gone []string
	r := &rooms{keep: time.Hour, teams: map[string]*room{}, news: make(chan struct{}),
		total: func(context.Context) (int64, error) { return total, nil },
		evict: func(_ context.Context, team string) error {
			mu.Lock()
			defer mu.Unlock()
			gone = append(gone, team)
			return nil
		}}
	for _, t := range teams {
		r.teams[t] = &room{}
	}
	return r, func() string {
		mu.Lock()
		defer mu.Unlock()
		out := strings.Join(gone, " ")
		gone = nil
		return out
	}
}

const gib = int64(1) << 30

func TestRoom(t *testing.T) {
	ctx, quiet := t.Context(), func(string) {}
	r, gone := world(10*gib, "a", "b", "c")
	run := func(team, kind string, need int64) {
		t.Helper()
		if err := r.begin(ctx, team); err != nil {
			t.Fatal(err)
		}
		if err := r.take(ctx, team, need, quiet); err != nil {
			t.Fatal(err)
		}
		r.end(team, kind, true)
	}
	run("a", "test", 4*gib)
	run("b", "test", 4*gib)
	if gone() != "" {
		t.Error("both fit")
	}
	run("c", "test", 4*gib)
	if got := gone(); got != "a" {
		t.Errorf("the oldest idle one goes, and only that: %q", got)
	}
	if err := r.take(ctx, "a", 11*gib, quiet); err == nil || !strings.Contains(err.Error(), "the server has 10.0 GiB") {
		t.Error(err)
	}
	r.teams["a"].limit = gib
	if err := r.take(ctx, "a", 2*gib, quiet); err == nil || !strings.Contains(err.Error(), "limit of the team a") {
		t.Error(err)
	}
}

func TestRunsWaitForRoom(t *testing.T) {
	r, gone := world(10*gib, "a", "b")
	quiet := func(string) {}
	if err := r.begin(t.Context(), "a"); err != nil {
		t.Fatal(err)
	}
	if err := r.take(t.Context(), "a", 6*gib, quiet); err != nil {
		t.Fatal(err)
	}
	waits, done := make(chan string, 1), make(chan error, 1)
	go func() {
		_ = r.begin(t.Context(), "b")
		done <- r.take(t.Context(), "b", 6*gib, func(s string) {
			if strings.HasPrefix(s, "waiting") {
				waits <- s
			}
		})
	}()
	if why := <-waits; !strings.Contains(why, "a 6.0 GiB") {
		t.Error(why)
	}
	r.end("a", "test", true)
	if err := <-done; err != nil || gone() != "a" {
		t.Error(err)
	}

	// what somebody is using stays, and who waits can give up
	r.end("b", "up", true)
	ctx, cancel := context.WithCancel(t.Context())
	if err := r.begin(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := r.take(ctx, "a", 6*gib, func(string) { cancel() }); err == nil || gone() != "" {
		t.Error(err)
	}
	r.teams["b"].since = time.Now().Add(-2 * time.Hour)
	if err := r.take(t.Context(), "a", 6*gib, quiet); err != nil || gone() != "b" {
		t.Error("what was held for too long goes")
	}
}

// Two runs that need more than they had must not wait for each other.
func TestNoDeadlock(t *testing.T) {
	r, _ := world(10*gib, "a", "b")
	for _, team := range []string{"a", "b"} {
		_ = r.begin(t.Context(), team)
		if err := r.take(t.Context(), team, 5*gib, func(string) {}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for _, team := range []string{"a", "b"} {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := r.take(ctx, team, 8*gib, func(string) {}); err != nil {
				t.Error(team, err)
			}
			r.end(team, "test", true)
		})
	}
	wg.Wait()
}

func TestTheClientFollowsARun(t *testing.T) {
	calls := 0
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			http.Error(w, `{"error":"who?"}`, 401)
			return
		}
		switch {
		case r.Method == "POST":
			fmt.Fprint(w, `{"id":"1","status":"queued"}`)
		case calls == 0: // the connection is lost
			calls++
			fmt.Fprint(w, "event: log\ndata: \"one\\ntw\"\n\n")
		default:
			fmt.Fprint(w, "event: log\ndata: \"one\\ntwo\\n\"\n\n: ping\n\nevent: log\ndata: \"three\\n\"\n\nevent: end\ndata: {\"id\":\"1\",\"status\":\"failed\",\"failed\":2}\n\n")
		}
	}))
	defer web.Close()
	var out strings.Builder
	run, err := Client{web.URL, "a", "tok"}.Run(t.Context(), history.Request{Kind: "test"}, &out)
	if err != nil || run.Status != "failed" || run.Failed != 2 || out.String() != "one\ntwo\nthree\n" {
		t.Errorf("%+v %v %q", run, err, out.String())
	}
	if _, err := (Client{web.URL, "a", "no"}).Run(t.Context(), history.Request{Kind: "test"}, &out); err == nil || !strings.Contains(err.Error(), "who?") {
		t.Error(err)
	}
}
