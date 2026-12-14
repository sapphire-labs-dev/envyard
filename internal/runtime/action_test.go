package runtime

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// The scenario checks what the service answered, all of it or an error.
func TestHTTPActionGivesTheResponseAsItIs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/login":
			http.Redirect(w, r, "/home", http.StatusFound)
		case "/big":
			io.WriteString(w, strings.Repeat("x", 3<<20))
		case "/huge":
			io.WriteString(w, strings.Repeat("x", maxResponse+1))
		}
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	port, _ := strconv.Atoi(u.Port())
	call := func(path string) (int, agentapi.HTTPResult, string) {
		body, _ := json.Marshal(agentapi.HTTPAction{Service: u.Hostname(), Port: port, Method: "POST", Path: path})
		w := httptest.NewRecorder()
		NewAgent("ns", nil).Handler().ServeHTTP(w, httptest.NewRequest("POST", "/http", strings.NewReader(string(body))))
		var res agentapi.HTTPResult
		_ = json.Unmarshal(w.Body.Bytes(), &res)
		return w.Code, res, w.Body.String()
	}
	if _, res, _ := call("/login"); res.Status != http.StatusFound {
		t.Errorf("redirect: %+v", res)
	}
	if _, res, _ := call("/big"); len(res.Body) != 3<<20 {
		t.Errorf("3 MB: got %d bytes", len(res.Body))
	}
	if code, _, msg := call("/huge"); code != http.StatusBadGateway || !strings.Contains(msg, "more than 16 MB") {
		t.Errorf("over the limit: %d %.200s", code, msg)
	}
}
