package ui

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/history"
	"github.com/sapphire-labs-dev/envyard/internal/load"
)

func server(t *testing.T) http.Handler {
	t.Helper()
	s, err := New(Config{WorkspaceFile: filepath.Join("..", "..", "examples", "acme", "envyard-workspace.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	s.history = history.Open(t.TempDir())
	return s.Handler()
}

func do(h http.Handler, method, url, body string, header map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, url, strings.NewReader(body))
	r.Host = "localhost:7070"
	for k, v := range header {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestGuardBlocksOtherSites(t *testing.T) {
	h := server(t)
	// DNS rebinding: a page on evil.example resolving to 127.0.0.1
	r := httptest.NewRequest("GET", "/api/workspace", nil)
	r.Host = "evil.example:7070"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Errorf("foreign host: %d", w.Code)
	}
	// CSRF: another site posting to the local server
	w = do(h, "POST", "/api/runs", `{"kind":"down"}`, map[string]string{"Origin": "https://evil.example", "Content-Type": "application/json"})
	if w.Code != http.StatusForbidden {
		t.Errorf("foreign origin: %d", w.Code)
	}
	// a form post (no preflight) is refused
	w = do(h, "POST", "/api/runs", `kind=down`, map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
	if w.Code != http.StatusUnsupportedMediaType {
		t.Errorf("form post: %d", w.Code)
	}
}

func TestUnknownOperationIsRefused(t *testing.T) {
	w := do(server(t), "POST", "/api/runs", `{"kind":"publish"}`, map[string]string{"Content-Type": "application/json"})
	if w.Code != http.StatusBadRequest {
		t.Errorf("%d %s", w.Code, w.Body)
	}
}

func TestWorkspaceAndPlan(t *testing.T) {
	h := server(t)
	w := do(h, "GET", "/api/workspace", "", nil)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	var v workspaceView
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Services) != 5 || len(v.Flows) != 2 {
		t.Fatalf("services=%d flows=%d", len(v.Services), len(v.Flows))
	}
	var orders serviceView
	for _, s := range v.Services {
		if s.Name == "orders" {
			orders = s
		}
	}
	if strings.Join(orders.Calls, ",") != "inventory,payments" || orders.Publishes[0].Name != "order-created" {
		t.Errorf("orders = %+v", orders)
	}
	steps := v.Flows[0].Files[0].Scenarios[0].Steps
	if len(steps) == 0 || steps[0].Text == "" || !strings.HasPrefix(v.Flows[0].Files[0].Path, "flows/") {
		t.Errorf("flow view = %+v", v.Flows[0])
	}

	w = do(h, "GET", "/api/plan?flow=orders&local=orders", "", nil)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	var p struct{ Services map[string]string }
	json.Unmarshal(w.Body.Bytes(), &p)
	if p.Services["orders"] != "real - build local" || !strings.HasPrefix(p.Services["inventory"], "mock") {
		t.Errorf("plan = %v", p.Services)
	}
}

// The browser iterates these lists: they must be [] in JSON, never null.
func TestWorkersAndTheTopicsTheyRead(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "request-reply", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	stock := viewOfService(lw, routesOf(lw), lw.MustService("stock"))
	if stock.Port != 0 || fmt.Sprint(stock.Consumes, stock.Publishes) != "[{{kafka order-requested} []}] [{kafka stock-reserved}]" {
		t.Errorf("stock = %+v", stock)
	}
}

func TestListsAreNeverNull(t *testing.T) {
	w := do(server(t), "GET", "/api/workspace", "", nil)
	if strings.Contains(w.Body.String(), "null") {
		t.Errorf("null in workspace JSON: %s", w.Body)
	}
}

func TestOtherPagesAndFilesStayOut(t *testing.T) {
	h := server(t)
	if got := do(h, "GET", "/", "", nil).Header().Get("Content-Security-Policy"); !strings.Contains(got, "frame-ancestors 'self'") {
		t.Errorf("another page could show the app in a frame: %q", got)
	}
	for _, id := range []string{"nope", "..%2F..%2Fdist%2Findex", "..%5C..%5Cdist%5Cindex"} {
		if w := do(h, "GET", "/api/runs/"+id+"/report.html", "", nil); w.Code != http.StatusNotFound {
			t.Errorf("report of %s: %d", id, w.Code)
		}
	}
}
