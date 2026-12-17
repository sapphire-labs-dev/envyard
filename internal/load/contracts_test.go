package load

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeAll(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, text := range files {
		f := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

const petsAPI = `{"openapi": "3.0.0", "info": {"title": "pets", "version": "1"}, "paths": {"/pets": {"get": {"responses": {"200":
{"description": "ok", "content": {"application/json": {"schema": {"type": "object", "properties": {"count": {"type": "integer"}}}}}}}}}}}`

// Envyard does not fetch contracts: a workspace that says how to, or a service that names one by an id, is an error.
func TestContractsAreFilesOfTheService(t *testing.T) {
	root := t.TempDir()
	const workspace = "name: w\nservices:\n  pets: { path: pets }\n"
	pets := "name: pets\nimage: { repository: a/pets }\nprovides: { http: { openapi: %s } }\n"
	for _, c := range []struct{ config, openapi, want string }{
		{"", "api.json", ""},
		{"", "'contract:pets-api'", "pets: provides.http.openapi is contract:pets-api: Envyard does not fetch contracts any more"},
		{"contracts:\n  fetch: curl {{id}} -o {{file}}\n", "api.json", "contracts: Envyard does not fetch contracts any more"},
		{"", "missing.json", "pets: provides.http.openapi file not found: missing.json"},
	} {
		writeAll(t, root, map[string]string{"envyard-workspace.yaml": workspace + c.config, "pets/envyard.yaml": fmt.Sprintf(pets, c.openapi), "pets/api.json": petsAPI})
		lw, err := Workspace(filepath.Join(root, "envyard-workspace.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		r := Validate(lw)
		if c.want == "" && !r.OK() || c.want != "" && (len(r.Errors) != 1 || !strings.Contains(r.Errors[0], c.want)) {
			t.Errorf("%q %s: %v", c.config, c.openapi, r.Errors)
		}
	}
}
