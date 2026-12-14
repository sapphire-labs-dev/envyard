package load_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/load"
)

func TestConsulAndCrateAreValidated(t *testing.T) {
	const svc = "image: { repository: r/a }\nport: 8080\n"
	for _, c := range []struct{ extra, want string }{
		{"requires: { infra: { consul: { kvFile: kv.json, kv: { a/b: '1' } }, cratedb: { scripts: [t.sql] }, postgres: {} } }\n", ""},
		{"requires: { infra: { cratedb: { scripts: [none.sql] } } }\n", "scripts file not found: none.sql"},
		{"requires: { infra: { postgres: { scripts: [t.sql] } } }\n", "scripts are only for cratedb"},
		{"requires: { infra: { redis: { kv: { a: b } } } }\n", "kv and kvFile are only for consul"},
		{"requires: { infra: { consul: { kvFile: none.json } } }\n", "kvFile file not found: none.json"},
		{"requires: { infra: { consul: { kvFile: t.sql } } }\n", "it is what 'consul kv export' writes"},
		{"requires: { infra: { consul: { kv: { /a: b } } } }\n", "the key '/a' must not be empty or start with '/'"},
		{"requires: { infra: { consul: { env: { X: '{{password}}' } } } }\n", "password"},
		{"provides: { consul: 'a b' }\n", "provides.consul: invalid name 'a b'"},
	} {
		ws := workspaceOf(t, "name: x\nservices:\n  a: { path: a }\n", svc+c.extra)
		for name, text := range map[string]string{"kv.json": `[{"key":"a","flags":0,"value":"MQ=="}]`, "t.sql": "SELECT 1"} {
			if err := os.WriteFile(filepath.Join(filepath.Dir(ws), "a", name), []byte(text), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		lw, err := load.Workspace(ws)
		if err != nil {
			t.Fatal(err)
		}
		got := strings.Join(load.Validate(lw).Errors, "\n")
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s  want %q, got %q", c.extra, c.want, got)
		}
	}
}

func TestServicesAgreeOnConsul(t *testing.T) {
	ws := workspaceOf(t, "name: x\nservices:\n  a: { path: a }\n  b: { path: b }\n",
		"image: { repository: r/a }\nport: 1\nrequires: { infra: { consul: { kv: { k: '1' } } } }\n")
	b := filepath.Join(filepath.Dir(ws), "b")
	if err := os.MkdirAll(b, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(b, "envyard.yaml"), []byte(
		"image: { repository: r/b }\nport: 1\nprovides: { consul: a }\nrequires: { infra: { consul: { kv: { k: '2' } } } }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	lw, err := load.Workspace(ws)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(load.Validate(lw).Errors, "\n")
	for _, want := range []string{"the key 'k' has another value in a", "provides.consul: 'a' is also the name of a"} {
		if !strings.Contains(got, want) {
			t.Errorf("want %q in %q", want, got)
		}
	}
}

func TestOwnInfra(t *testing.T) {
	const svc = "image: { repository: r/a }\nport: 8080\nrequires: { infra: { mail: { env: { MAIL: '{{host}}:{{port}} {{url}}' } } } }\n"
	for _, c := range []struct{ infra, want string }{
		{"mail: { image: 'x/mail:1', port: 1025, morePorts: [8025], health: /up, files: { /etc/mail.conf: a/envyard.yaml } }", ""},
		{"other: { image: x, port: 1 }", "unknown infra capability 'mail'"},
		{"mail: { port: 1025 }", "infra.mail: image is required"},
		{"mail: { image: x }", "infra.mail: port must be from 1 to 65535 (got 0)"},
		{"mail: { image: x, port: 1, morePorts: [1] }", "infra.mail: port 1 is there twice"},
		{"mail: { image: x, port: 1, health: up }", "health is an HTTP path"},
		{"mail: { image: x, port: 1, files: { etc/x: none.conf } }", "'etc/x' must be an absolute path"},
		{"mail: { image: x, port: 1, files: { /etc/x: none.conf } }", "file not found: none.conf"},
		{"mail: { image: x, port: 1 }, postgres: { image: 'postgres:14', memory: 512Mi }, redis: { memory: 64Mi }", ""},
		{"mail: { image: x, port: 1 }, kafka: { image: x, port: 1 }", "infra.kafka: Envyard has 'kafka': only its image and memory"},
		{"mail: { image: x, port: 1 }, redis: { memory: 1 giga }", "infra.redis: invalid memory '1 giga'"},
		{"mail: { image: x, port: 1 }, a: { image: x, port: 1 }", "infra.a: there is a service with this name"},
		{"mail: { image: x, port: 1 }, Bad_: { image: x, port: 1 }", "invalid name 'Bad_'"},
	} {
		lw, err := load.Workspace(workspaceOf(t, "name: x\nservices:\n  a: { path: a }\ninfra: { "+c.infra+" }\n", svc))
		if err != nil {
			t.Fatal(err)
		}
		got := strings.Join(load.Validate(lw).Errors, "\n")
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s\n  want %q, got %q", c.infra, c.want, got)
		}
	}
}
