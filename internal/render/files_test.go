package render_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/render"
)

// workspace writes some files and loads the workspace that they are.
func workspace(t *testing.T, files map[string]string) *model.LoadedWorkspace {
	t.Helper()
	dir := t.TempDir()
	for name, text := range files {
		file := filepath.Join(dir, name)
		if err := errors.Join(os.MkdirAll(filepath.Dir(file), 0o755), os.WriteFile(file, []byte(text), 0o644)); err != nil {
			t.Fatal(err)
		}
	}
	lw, err := load.Workspace(filepath.Join(dir, "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return lw
}

const base = "name: t\ncluster: { namespace: mine }\nservices:\n  a: { path: a }\n  b: { path: b }\n"

func TestFilesOfAService(t *testing.T) {
	lw := workspace(t, map[string]string{
		"envyard-workspace.yaml": base,
		"a/envyard.yaml": "image: { repository: x/a }\nhealth: /h\nfiles: { /etc/a.json: a.json, /etc/b.txt: b.txt }\n" +
			"requires: { infra: { redis: {} }, services: { b: {} } }\n",
		"a/a.json":       `{"redis":"{{infra.redis.host}}:{{ infra.redis.port }}","b":"{{services.b.url}}","own":"{{name}}"}`,
		"a/b.txt":        "token={{secret.TOKEN}}",
		"b/envyard.yaml": "kind: External\n",
	})
	if r := load.Validate(lw); len(r.Errors)+len(r.Warnings) > 0 {
		t.Fatal(r)
	}
	p, err := plan.Make(lw, plan.Source{Flow: "f", Participants: []string{"a", "b"}, Observed: []string{"a"}}, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Services) != 2 || p.Services[1].Mode != plan.MockWireMock {
		t.Fatalf("b never runs for real: %+v", p.Services)
	}
	objs, err := render.Render(lw, p, render.Options{RuntimeImage: "r"})
	if err != nil {
		t.Fatal(err)
	}
	secrets := render.TakeSecrets(objs, "1")
	y, err := k8s.ToYAML(objs)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(y, `{"redis":"redis:6379","b":"http://b:8080","own":"{{name}}"}`) {
		t.Errorf("the addresses are not in the file:\n%s", y)
	}
	if strings.Contains(y, "secret.TOKEN") || secrets["a-files.file-1"] != "token={{secret.TOKEN}}" {
		t.Errorf("the file with a secret goes in the Secret: %v", secrets)
	}
	if n := strings.Count(y, "namespace: mine"); n < len(objs)-1 || strings.Contains(y, "namespace: envyard") {
		t.Errorf("%d objects of %d are in the namespace", n, len(objs))
	}
}

func TestWhatIsWrongWithTheNewFields(t *testing.T) {
	for _, c := range []struct{ workspace, a, want string }{
		{"", "files: { /etc/a: none }", "a: files: file not found: none"},
		{"", "files: { etc/a: f }", "must be an absolute path"},
		{"", "files: { /etc/a: f }", "unknown address '{{infra.redis.host}}'"},
		{"", "mock: { wiremock: w }", "a: mock.wiremock: no *.json mappings in"},
		{"topics: { t: { avro: none.avsc } }", "", "workspace topics: provides.events[t].avro file not found: none.avsc"},
		{"registry: { port: 99999 }", "", "registry.port must be from 1 to 65535"},
	} {
		lw := workspace(t, map[string]string{"envyard-workspace.yaml": base + c.workspace, "b/envyard.yaml": "kind: External",
			"a/envyard.yaml": "image: { repository: x/a }\nhealth: /h\n" + c.a, "a/f": "{{infra.redis.host}}", "a/w/x": ""})
		if got := strings.Join(load.Validate(lw).Errors, "\n"); !strings.Contains(got, c.want) {
			t.Errorf("%s%s: want %q, got %q", c.workspace, c.a, c.want, got)
		}
	}
	lw := workspace(t, map[string]string{"envyard-workspace.yaml": strings.Replace(base, "mine", "kube-system", 1),
		"a/envyard.yaml": "image: { repository: x/a }", "b/envyard.yaml": "kind: External\nimage: { repository: x }"})
	r := load.Validate(lw)
	if got := strings.Join(r.Errors, "\n"); !strings.Contains(got, "'kube-system' belongs to Kubernetes") || !strings.Contains(got, "b: it is External") {
		t.Errorf("got %q", got)
	}
	if len(r.Warnings) != 1 || !strings.HasPrefix(r.Warnings[0], "a: without 'health'") {
		t.Errorf("got %q", r.Warnings)
	}
}
