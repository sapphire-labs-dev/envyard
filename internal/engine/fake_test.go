package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// machine plays kind, kubectl, Docker and the agent in the cluster. It writes down what it is asked to do.
type machine struct {
	mu    sync.Mutex
	calls []string
	fail  map[string]error  // by call
	on    map[string]func() // by call

	exists      bool
	flow, shape string
	applied     string // every manifest but the secrets
	secrets     string
	missing     map[string]execx.ImageStatus
	ids         map[string]string
}

func (m *machine) do(format string, a ...any) error {
	call := fmt.Sprintf(format, a...)
	m.mu.Lock()
	m.calls = append(m.calls, call)
	on, err := m.on[call], m.fail[call]
	m.mu.Unlock()
	if on != nil {
		on()
	}
	return err
}

func (m *machine) took() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := strings.Join(m.calls, "\n")
	m.calls = nil
	return out
}

func (m *machine) Lock(context.Context, string, func(string)) (func(), error) { return func() {}, nil }
func (m *machine) Exists(context.Context) (bool, error)                       { return m.exists, m.fail["exists"] }
func (m *machine) Create(context.Context, string) error                       { m.exists = true; return m.do("create") }
func (m *machine) Delete(context.Context) error                               { m.exists = false; return m.do("delete") }
func (m *machine) HostPort(context.Context, int) int                          { return 30080 }
func (m *machine) UseRegistry(_ context.Context, hosts []string) error {
	return m.do("mirror %v", hosts)
}
func (m *machine) UseThisMachine(_ context.Context, hosts []string) error {
	return m.do("this machine %v", hosts)
}
func (m *machine) LoadImages(_ context.Context, images ...string) error {
	return m.do("load %s", strings.Join(images, " "))
}
func (m *machine) ImageID(_ context.Context, image string) string { return m.ids[image] }
func (m *machine) Active(context.Context) (string, string)        { return m.flow, m.shape }
func (m *machine) DeleteNamespace(context.Context) error {
	m.flow, m.shape = "", ""
	return m.do("delete namespace")
}
func (m *machine) Apply(_ context.Context, file string) error {
	b, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	m.applied += string(b)
	if _, after, ok := strings.Cut(string(b), "envyard.io/flow: "); ok {
		m.flow, _, _ = strings.Cut(after, "\n")
	}
	if _, after, ok := strings.Cut(string(b), "envyard.io/shape: "); ok {
		m.shape, _, _ = strings.Cut(after, "\n")
	}
	return m.do("apply %s", filepath.Base(file))
}
func (m *machine) ApplySecret(_ context.Context, manifest []byte) error {
	m.secrets += string(manifest)
	return m.do("secret")
}
func (m *machine) WaitRollouts(ctx context.Context, names []string, _ time.Duration) error {
	if err := m.do("wait %s", strings.Join(names, " ")); err != nil {
		return err
	}
	return ctx.Err()
}
func (m *machine) Restart(_ context.Context, service string, _ map[string]*string) error {
	return m.do("restart %s", service)
}
func (m *machine) RestoreEnv(context.Context) ([]string, error)   { return nil, nil }
func (m *machine) ServiceLog(context.Context, string, int) string { return "" }
func (m *machine) LogSince(_ context.Context, service string, _ time.Time) string {
	return "the log of " + service + " says s3cret"
}
func (m *machine) Digests(context.Context) (map[string]string, error) {
	return map[string]string{"a": "sha256:aaa", "b": "sha256:bbb"}, nil
}
func (m *machine) SaveLogs(_ context.Context, services []string, _ string, _ func(string) string) (int, error) {
	return len(services), m.do("logs %v", services)
}

// Forward starts the agent: every service answers 200.
func (m *machine) Forward(context.Context, string, int) (string, func(), error) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			if err := m.do("agent %s", r.URL.Path); err != nil {
				http.Error(w, `{"error":"`+err.Error()+`"}`, http.StatusInternalServerError)
				return
			}
		}
		if r.Method == http.MethodGet {
			fmt.Fprint(w, "[]")
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": 200})
	}))
	return srv.URL, srv.Close, m.do("forward")
}

func (m *machine) Build(_ context.Context, out io.Writer, s *model.LoadedService, image string) error {
	fmt.Fprintf(out, "compiling\n%s", s.Name)
	m.mu.Lock()
	m.ids[image] = "id of " + s.Name
	m.mu.Unlock()
	return m.do("build %s", s.Name)
}
func (m *machine) BuildRuntime(context.Context, string) (string, error) {
	return "runtime:1", m.do("build runtime")
}
func (m *machine) EnsureRegistry(context.Context, int) error          { return m.do("registry") }
func (m *machine) RegistryHas(context.Context, string) (string, bool) { return "", false }
func (m *machine) Ask(_ context.Context, image string) (execx.ImageStatus, string) {
	if m.missing[image] == execx.ImageFound {
		return execx.ImageFound, m.ids["published "+image]
	}
	return m.missing[image], ""
}
func (m *machine) Logins([]string) (map[string]execx.Login, error) {
	return map[string]execx.Login{"ghcr.io": {Username: "me", Password: "hunter2"}}, nil
}

// setUp is an engine with a machine, and a workspace with 2 services and a flow for each one.
func setUp(t *testing.T) (*Engine, *machine, *model.LoadedWorkspace, *flowyard.Catalog, *strings.Builder) {
	t.Helper()
	dir := t.TempDir()
	for name, text := range map[string]string{
		"envyard-workspace.yaml": "name: t\nservices:\n  a: { path: a }\n  b: { path: b }\n",
		"a/envyard.yaml": "image: { repository: ghcr.io/x/a, build: { type: dockerfile } }\nport: 8080\nenv: { TOKEN: '{{secret.TOKEN}}' }\n" +
			"requires: { infra: { s3: { buckets: [files] }, postgres: {} } }\nprovides: { http: { openapi: api.yaml } }\n",
		"b/envyard.yaml": "image: { repository: ghcr.io/x/b, build: { type: dockerfile } }\nport: 8080\nprovides: { http: { openapi: api.yaml } }\n",
		"a/Dockerfile":   "FROM scratch\n",
		"b/Dockerfile":   "FROM scratch\n",
		"a.flowyard":     "@flow('fa')\n\n@reset\nScenario: one\n  When [HTTP] GET /x inputs [a]\n  Then [a] [HTTP] responds 200\n\nScenario: two\n  When [HTTP] GET /x inputs [a]\n  Then [a] [HTTP] responds 200\n",
		"b.flowyard":     "@flow('fb')\n\nScenario: one\n  When [HTTP] GET /x inputs [b]\n  Then [b] [HTTP] responds 200\n",
	} {
		file := filepath.Join(dir, name)
		if err := errors.Join(os.MkdirAll(filepath.Dir(file), 0o755), os.WriteFile(file, []byte(text), 0o644)); err != nil {
			t.Fatal(err)
		}
	}
	api := "openapi: 3.0.0\ninfo: { title: t, version: '1' }\npaths: { /x: { get: { responses: { '200': { description: ok } } } } }\n"
	for _, s := range []string{"a", "b"} {
		if err := os.WriteFile(filepath.Join(dir, s, "api.yaml"), []byte(api), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("TOKEN", "s3cret")
	lw, err := load.Workspace(filepath.Join(dir, "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if r := load.Validate(lw); !r.OK() {
		t.Fatal(r.Errors)
	}
	cat, err := flowyard.Load(lw, []string{dir}, nil)
	if err != nil || len(cat.Diagnostics) > 0 {
		t.Fatal(err, cat.Diagnostics)
	}
	m, out := &machine{fail: map[string]error{}, on: map[string]func(){}, ids: map[string]string{}}, &strings.Builder{}
	return &Engine{Out: out, cluster: func(string) Cluster { return m }, docker: m}, m, lw, cat, out
}
