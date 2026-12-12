package load

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/render"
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

// pets has its contract outside of its repository, and shop inside: both work in the same workspace.
func TestContractsFromOutsideTheServices(t *testing.T) {
	root := t.TempDir()
	const workspace = "name: w\nservices:\n  shop: { path: shop }\n  pets: { path: pets }\n"
	writeAll(t, root, map[string]string{
		"envyard-workspace.yaml": workspace + "contracts:\n  fetch: not-run {{id}} {{file}}\n",
		"shop/envyard.yaml": "name: shop\nimage: { repository: a/shop }\nprovides: { http: { openapi: api.json } }\n" +
			"requires: { services: { pets: {} } }\n",
		"shop/api.json":     petsAPI,
		"pets/envyard.yaml": "name: pets\nimage: { repository: a/pets }\nprovides: { http: { openapi: 'contract:pets-api/versions/3' } }\n",
		"pets.flowyard": "@flow('f')\n\nScenario: s\n  When [HTTP] GET /pets inputs [pets]\n" +
			"  Then [pets] [HTTP] responds 200 with { \"count\": \"many\" }\n",
	})
	file := filepath.Join(root, "envyard-workspace.yaml")
	lw, err := Workspace(file)
	if err != nil {
		t.Fatal(err)
	}
	if r := Validate(lw); !r.OK() {
		t.Fatalf("errors = %v", r.Errors)
	}
	if _, err := os.Stat(filepath.Join(root, ".envyard", "contracts")); err == nil {
		t.Error("loading a workspace must not fetch contracts")
	}
	lw.Services["pets"].Fetch = func(id string) (string, error) {
		if id != "pets-api/versions/3" {
			t.Errorf("id = %s", id)
		}
		return filepath.Join(root, "shop", "api.json"), nil
	}
	p, err := plan.Make(lw, plan.Source{Flow: "f", Participants: []string{"shop"}}, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	objs, err := render.Render(lw, p, render.Options{})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, o := range objs {
		found = found || strings.Contains(fmt.Sprint(o["data"]), "openapi.yaml:"+petsAPI)
	}
	if !found {
		t.Error("the mock of pets does not have the fetched contract")
	}
	cat, err := flowyard.Load(lw, []string{root}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if d := cat.Diagnostics; len(d) != 1 || !strings.Contains(d[0].Msg, "does not match the contract of [pets]") {
		t.Errorf("diagnostics = %v", d)
	}

	for config, want := range map[string]string{
		"":                                   "pets: provides.http.openapi is contract:pets-api/versions/3, but the workspace has no contracts.fetch",
		"contracts:\n  fetch: curl {{id}}\n": "contracts.fetch must use",
	} {
		writeAll(t, root, map[string]string{"envyard-workspace.yaml": workspace + config})
		lw, err := Workspace(file)
		if err != nil {
			t.Fatal(err)
		}
		if r := Validate(lw); len(r.Errors) != 1 || !strings.Contains(r.Errors[0], want) {
			t.Errorf("%q: %v", config, r.Errors)
		}
	}
}
