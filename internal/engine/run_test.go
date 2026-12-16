package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

var local = TestOptions{Plan: plan.Options{Local: []string{"all"}}}

// inOrder tells whether the lines are in a text, one after the other.
func inOrder(text string, lines ...string) bool {
	for _, l := range lines {
		_, after, ok := strings.Cut(text, l)
		if !ok {
			return false
		}
		text = after
	}
	return true
}

func TestFlowsRunOneAfterTheOther(t *testing.T) {
	e, m, lw, cat, out := setUp(t)
	res, modes, err := e.Test(t.Context(), lw, cat, []string{"fa", "fb"}, local)
	if err != nil || res.Passed != 3 || res.Failed != 0 {
		t.Fatalf("%+v %v\n%s", res, err, out)
	}
	calls := m.took()
	if !inOrder(calls, "create", "build runtime", "build a", "load runtime:1 ghcr.io/x/a:envyard-dev",
		"apply base.yaml", "wait envyard-agent", "agent /s3/buckets", "apply resources.yaml", "wait ", "agent /reset", "agent /http",
		"build b", "delete namespace", "apply resources.yaml", "agent /http") {
		t.Errorf("calls:\n%s", calls)
	}
	for _, once := range []string{"create", "build runtime", "build a", "agent /reset", "delete namespace"} {
		if n := strings.Count(calls+"\n", once+"\n"); n != 1 {
			t.Errorf("%d x %s", n, once)
		}
	}
	if modes["fa"]["a"] != "real - build local" {
		t.Errorf("modes = %v", modes)
	}
	if strings.Contains(m.applied+out.String(), "s3cret") || !strings.Contains(m.secrets, "s3cret") {
		t.Error("the value of a secret goes only through ApplySecret")
	}

	// the same flow again stays; without a deploy, nothing is built or applied
	if _, _, err := e.Test(t.Context(), lw, cat, []string{"fb"}, local); err != nil {
		t.Fatal(err)
	}
	if calls := m.took(); strings.Contains(calls, "delete namespace") || strings.Contains(calls, "build") {
		t.Errorf("calls:\n%s", calls)
	}
	skip := local
	skip.SkipDeploy = true
	if _, _, err := e.Test(t.Context(), lw, cat, []string{"fb"}, skip); err != nil {
		t.Fatal(err)
	}
	if calls := m.took(); !strings.HasPrefix(calls, "forward\nagent /reach") {
		t.Errorf("calls:\n%s", calls)
	}
}

func TestAFlowThatDoesNotComeUp(t *testing.T) {
	e, m, lw, cat, out := setUp(t)
	m.fail["build a"] = errors.New("no compiler for s3cret")
	res, _, err := e.Test(t.Context(), lw, cat, []string{"fa", "fb"}, local)
	if err != nil || res.Passed != 1 || res.Failed != 2 || !strings.Contains(res.Cases[0].Failures[0], "no compiler for (secret TOKEN)") {
		t.Errorf("%+v %v", res, err)
	}

	m.fail = map[string]error{"agent /http": errors.New("connection refused")}
	m.took()
	if res, _, _ = e.Test(t.Context(), lw, cat, []string{"fa"}, local); res.Failed != 2 || !strings.Contains(m.took(), "logs [a]") {
		t.Errorf("%+v", res)
	}

	m.fail, m.exists = map[string]error{"create": errors.New("no disk")}, false
	if res, _, err = e.Test(t.Context(), lw, cat, []string{"fa", "fb"}, local); err == nil || len(res.Cases) != 2 {
		t.Errorf("without a cluster no other flow runs: %+v %v\n%s", res, err, out)
	}
}

func TestPublishedImages(t *testing.T) {
	e, m, lw, cat, out := setUp(t)
	if res, _, err := e.Test(t.Context(), lw, cat, []string{"fa"}, TestOptions{}); err != nil || res.Passed != 2 {
		t.Fatalf("%+v %v\n%s", res, err, out)
	}
	if strings.Contains(m.took(), "build a") || strings.Contains(m.applied+out.String(), "hunter2") {
		t.Error("a published image is not built, and its login is not shown")
	}
	for status, want := range map[execx.ImageStatus]string{execx.ImageMissing: "not available. Otherwise", execx.ImageDenied: "docker login ghcr.io"} {
		m.missing = map[string]execx.ImageStatus{"ghcr.io/x/a:main": status, "ghcr.io/x/a:latest": status}
		res, _, _ := e.Test(t.Context(), lw, cat, []string{"fa"}, TestOptions{})
		if res.Failed != 2 || !strings.Contains(res.Cases[0].Failures[0], want) {
			t.Errorf("%+v", res)
		}
	}
}

func TestCancel(t *testing.T) {
	for _, at := range []string{"build a", "agent /s3/buckets", "apply resources.yaml", "agent /reset", "agent /http"} {
		t.Run(at, func(t *testing.T) {
			e, m, lw, cat, _ := setUp(t)
			var last Event
			e.OnEvent = func(ev Event) {
				if ev.Type == "stage" {
					last = ev
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			m.on[at] = cancel
			res, _, err := e.Test(ctx, lw, cat, []string{"fa", "fb"}, local)
			if !errors.Is(err, ErrCancelled) || len(res.Cases) != 0 {
				t.Fatalf("%+v %v", res, err)
			}
			if calls := strings.Split(m.took(), "\n"); slices.Contains(calls, "build b") || slices.Contains(calls, "delete") {
				t.Errorf("calls: %q", calls)
			}
			if last.Status != runner.Cancelled {
				t.Errorf("last stage = %+v", last)
			}
		})
	}
	e, m, lw, cat, _ := setUp(t)
	ctx, cancel := context.WithCancel(t.Context())
	m.on["build a"] = cancel
	fl, _ := cat.Get("fa")
	p, err := PlanFor(lw, fl, local.Plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Up(ctx, lw, p, DeployOptions{}); !errors.Is(err, ErrCancelled) {
		t.Errorf("up: %v", err)
	}
}

func TestDown(t *testing.T) {
	e, m, lw, _, _ := setUp(t)
	if was, err := e.Down(t.Context(), lw); was || err != nil {
		t.Error(was, err)
	}
	m.exists = true
	if was, err := e.Down(t.Context(), lw); !was || err != nil || m.took() != "delete" {
		t.Error(was, err)
	}
}

// What other runs left goes away once, unless the environment is new or the user wants it.
func TestAReusedEnvironmentIsCleaned(t *testing.T) {
	e, m, lw, cat, out := setUp(t)
	only, err := cat.Select([]string{"two"})
	if err != nil {
		t.Fatal(err)
	}
	opt := local
	opt.Only = only
	for _, c := range []struct {
		name        string
		skip, keep  bool
		seeded, all int
	}{{"new", false, false, 1, 0}, {"again", false, false, 0, 1}, {"without a deploy", true, false, 0, 1}, {"--keep-data", true, true, 0, 0}} {
		opt.SkipDeploy, opt.KeepData = c.skip, c.keep
		res, _, err := e.Test(t.Context(), lw, cat, []string{"fa"}, opt)
		if err != nil || len(res.Cases) != 1 || res.Cases[0].Name != "two" {
			t.Fatalf("%s: %+v %v\n%s", c.name, res, err, out)
		}
		calls := m.took()
		if strings.Count(calls, "agent /seeded") != c.seeded || strings.Count(calls, "agent /reset") != c.all {
			t.Errorf("%s:\n%s", c.name, calls)
		}
	}
}

// All the flows in one environment: one deploy, and each flow finds no data of the others.
func TestFlowsTogether(t *testing.T) {
	e, m, lw, cat, out := setUp(t)
	opt := local
	opt.Together = true
	res, modes, err := e.Test(t.Context(), lw, cat, []string{"fa", "fb"}, opt)
	if err != nil || res.Passed != 3 || len(res.Cases) != 3 || res.Cases[2].Flow != "fb" {
		t.Fatalf("%+v %v\n%s", res, err, out)
	}
	calls := m.took()
	if !inOrder(calls, "apply resources.yaml", "agent /seeded", "agent /http", "agent /reset", "agent /http") ||
		strings.Count(calls, "apply resources.yaml") != 1 || strings.Contains(calls, "delete namespace") {
		t.Errorf("calls:\n%s", calls)
	}
	if modes["fa"]["b"] == "" || modes["fb"]["a"] == "" {
		t.Errorf("modes = %v", modes)
	}
}

// A pod is replaced when its tag has another image, built here or published, and only then.
func TestPodsFollowTheirImages(t *testing.T) {
	for name, opt := range map[string]TestOptions{"built": local, "published": {}} {
		t.Run(name, func(t *testing.T) {
			e, m, lw, cat, out := setUp(t)
			m.ids["published ghcr.io/x/b:latest"] = "id of b"
			stamp := func() string {
				m.applied = ""
				if _, _, err := e.Test(t.Context(), lw, cat, []string{"fb"}, opt); err != nil {
					t.Fatal(err, out)
				}
				_, after, _ := strings.Cut(m.applied, "envyard.io/image: ")
				id, _, _ := strings.Cut(after, "\n")
				return id
			}
			if a, b := stamp(), stamp(); a != "id of b" || a != b {
				t.Errorf("the same image: %q, then %q", a, b)
			}
			m.ids["published ghcr.io/x/b:latest"], m.ids["ghcr.io/x/b:envyard-dev"] = "another", "another"
			if got := stamp(); got != "another" {
				t.Errorf("another image: %q", got)
			}
			delete(m.ids, "published ghcr.io/x/b:latest")
			delete(m.ids, "ghcr.io/x/b:envyard-dev")
			if a := stamp(); a == "" || a == "another" {
				t.Errorf("unknown: %q", a)
			}
		})
	}
}
