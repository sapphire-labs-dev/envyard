package fetch

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

func TestGet(t *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("needs curl")
	}
	var asked atomic.Int32
	var down atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		switch {
		case down.Load() || r.URL.Path == "/missing/content":
			http.Error(w, "nope", http.StatusNotFound)
		case r.URL.Path == "/big/content":
			for r.Context().Err() == nil { // it never ends
				_, _ = w.Write(make([]byte, 1<<16))
			}
		case r.URL.Path != "/empty/content":
			_, _ = w.Write([]byte(r.URL.String()))
		}
	}))
	defer srv.Close()
	var warnings bytes.Buffer
	old := Warnings
	Warnings = &warnings
	defer func() { Warnings = old }()

	NewRun()
	root := filepath.Join(t.TempDir(), "a folder") // quotes, an ampersand and a space must survive the shell
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	command := `curl -sS -f -o {{file}} "` + srv.URL + `/{{id}}/content?a=1&b=2"`
	get := func(id string) (string, error) {
		path, err := Get(root, model.Contracts{Fetch: command, Limit: 5}, id)
		if err != nil {
			return "", err
		}
		b, err := os.ReadFile(path)
		return string(b), err
	}
	for range 2 {
		if got, err := get("team/payments:3"); err != nil || got != "/team/payments:3/content?a=1&b=2" {
			t.Fatalf("got %q, %v", got, err)
		}
	}
	if n := asked.Load(); n != 1 {
		t.Errorf("fetched %d times in a run", n)
	}
	if _, err := get("missing"); err == nil || !strings.Contains(err.Error(), "contract:missing") {
		t.Errorf("missing: %v", err)
	}
	if _, err := get("empty"); err == nil {
		t.Error("an empty contract is an error")
	}
	for _, id := range []string{"", "a b", "x;rm", "x&calc", "$(x)", "`x`", "%PATH%", "../x", "-o", "a\nb", `a"b`, "a|b", "a>b"} {
		if _, err := get(id); err == nil || !strings.Contains(err.Error(), "invalid contract id") {
			t.Errorf("id %q: %v", id, err)
		}
	}

	if _, err := get("big"); err == nil || !strings.Contains(err.Error(), "bigger than") {
		t.Errorf("big: %v", err)
	}
	if _, err := get("a"); err != nil {
		t.Error(err)
	}
	if _, err := get("b"); err == nil || !strings.Contains(err.Error(), "already fetched 5 contracts") {
		t.Errorf("over the limit: %v", err)
	}
	if _, err := get("a"); err != nil {
		t.Errorf("one that was already fetched: %v", err)
	}

	down.Store(true)
	NewRun()
	if got, err := get("team/payments:3"); err != nil || got == "" || !strings.Contains(warnings.String(), "using the last copy") {
		t.Errorf("offline: %q, %v, warnings %q", got, err, warnings.String())
	}
}
