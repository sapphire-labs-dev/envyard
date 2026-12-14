package runner

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// The file goes as it is, also a binary one, and an error does not repeat the whole request.
func TestPutFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "a.bin")
	content := string([]byte{0, 0xff, '%'})
	if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	status := http.StatusNoContent
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var o agentapi.PutObject
		b, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal([]byte(r.URL.Query().Get("object")), &o); err != nil || r.URL.Path != "/s3/file" ||
			o.Key != "in/1 é&+.bin" || o.Headers["a"] != "b" || string(b) != content {
			t.Errorf("%s %+v %q %v", r.URL.Path, o, b, err)
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()
	put := func() error {
		return NewAgentClient(t.Context(), srv.URL).PutFile(agentapi.PutObject{Bucket: "b", Key: "in/1 é&+.bin", Headers: map[string]string{"a": "b"}}, file)
	}
	if err := put(); err != nil {
		t.Fatal(err)
	}
	status = http.StatusBadGateway
	if err := put(); err == nil || strings.Contains(err.Error(), "object=") {
		t.Errorf("error = %v", err)
	}
}
