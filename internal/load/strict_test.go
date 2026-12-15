package load_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/load"
)

// workspaceOf writes a workspace with one service.
func workspaceOf(t *testing.T, workspace, service string) string {
	t.Helper()
	dir := t.TempDir()
	for name, text := range map[string]string{"ws.yaml": workspace, "a/envyard.yaml": service} {
		f := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "ws.yaml")
}

func TestTyposAreErrors(t *testing.T) {
	const ws, svc = "name: x\nservices:\n  a: { path: a }\n", "image: { repository: r/a }\n"
	for _, c := range []struct{ workspace, service, want string }{
		{ws, svc + "healht: /up\n", "line 2: unknown field 'healht'"},
		{ws, svc + "requires:\n  infra:\n    kafka:\n      envs: {}\n", "line 5: unknown field 'envs'"},
		{"cluster: { hostport: 1 }\n" + ws, svc, "line 1: unknown field 'hostport'"},
		{ws, "port: [1]\n", "cannot parse"},
		{ws, "apiVersion: envyard.io/v9\nnewField: 1\n", "apiVersion 'envyard.io/v9' is not supported: this envyard reads envyard.io/v1alpha1"},
		{"kind: Service\n" + ws, svc, "kind is 'Service', but a Workspace is expected here"},
		{ws, "kind: Workspace\n" + svc, "kind is 'Workspace', but a Service or External is expected here"},
	} {
		if _, err := load.Workspace(workspaceOf(t, c.workspace, c.service)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("want %q, got %v", c.want, err)
		}
	}
	if _, err := load.Workspace(workspaceOf(t, ws, "")); err != nil { // Validate says what it lacks
		t.Errorf("an empty manifest: %v", err)
	}
}

func TestNamesAndPorts(t *testing.T) {
	for _, c := range []struct{ name, extra, port, want string }{
		{"My_Service", "", "8080", "invalid service name 'My_Service'"},
		{"kafka", "", "8080", "'kafka' is the name of a piece of infrastructure"},
		{"envyard-agent", "", "8080", "reserved"},
		{"a-proxy", "", "8080", "reserved"},
		{"a", "", "80800", "port must be"},
		{"a", "", "8080\nmorePorts: [9090]\nhealthPort: 8081", ""},
		{"a", "", "8080\nhealthPort: 80800", "healthPort must be from 1 to 65535"},
		{"a", "", "8080\nmorePorts: [0]", "morePorts must be from 1 to 65535"},
		{"a", "", "8080\nmorePorts: [8080]", "the port 8080 is there twice"},
		{"a", "", "8080\nmorePorts: [9901]", "Envyard uses the port 9901"},
		{"a", "cluster: { hostPort: 99999 }\n", "8080", "cluster.hostPort must be"},
		{"a", "cluster: { name: --help }\n", "8080", "invalid cluster name"},
		{"a", "", "8080", ""},
	} {
		lw, err := load.Workspace(workspaceOf(t, "name: x\n"+c.extra+"services:\n  "+c.name+": { path: a }\n", "image: { repository: r/a }\nport: "+c.port+"\n"))
		if err != nil {
			t.Fatal(err)
		}
		got := strings.Join(load.Validate(lw).Errors, "\n")
		if !strings.Contains(got, c.want) || (c.want == "" && got != "") {
			t.Errorf("%+v: %q", c, got)
		}
	}
}
