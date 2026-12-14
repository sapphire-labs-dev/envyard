package runtime

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

func TestHTTPActionTimeout(t *testing.T) {
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer slow.Close()
	defer close(release)
	u, _ := url.Parse(slow.URL)
	port, _ := strconv.Atoi(u.Port())

	body, _ := json.Marshal(agentapi.HTTPAction{Service: u.Hostname(), Port: port, Method: "POST", Path: "/orders", TimeoutMS: 100})
	w := httptest.NewRecorder()
	start := time.Now()
	NewAgent("ns", nil).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/http", strings.NewReader(string(body))))
	if w.Code != http.StatusGatewayTimeout || !strings.Contains(w.Body.String(), "no response after 100ms") {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("took %s", d)
	}
}
