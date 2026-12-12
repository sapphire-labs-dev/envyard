package fetch

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestGet(t *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("needs curl")
	}
	var asked []string
	up := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.URL.String())
		switch {
		case !up || r.URL.Path == "/missing/content":
			http.Error(w, "nope", http.StatusNotFound)
		case r.URL.Path != "/empty/content":
			_, _ = w.Write([]byte(r.URL.String()))
		}
	}))
	defer srv.Close()
	var warnings bytes.Buffer
	old := Warnings
	Warnings = &warnings
	defer func() { Warnings = old }()

	root := filepath.Join(t.TempDir(), "a folder") // quotes, an ampersand and a space must survive the shell
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	command := `curl -sS -f -o {{file}} "` + srv.URL + `/{{id}}/content?a=1&b=2"`
	get := func(id string) (string, error) {
		path, err := Get(root, command, id)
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
	if len(asked) != 1 {
		t.Errorf("fetched %d times in a run", len(asked))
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

	up = false
	NewRun()
	if got, err := get("team/payments:3"); err != nil || got == "" || !strings.Contains(warnings.String(), "using the last copy") {
		t.Errorf("offline: %q, %v, warnings %q", got, err, warnings.String())
	}
}
