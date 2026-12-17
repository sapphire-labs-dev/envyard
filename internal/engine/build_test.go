package engine

import (
	"errors"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/plan"
)

func TestBuilds(t *testing.T) {
	e, m, lw, _, out := setUp(t)
	build := func(all bool) (string, error) {
		out.Reset()
		p := &plan.Plan{Services: []plan.Service{{Name: "a", Image: "a:1"}, {Name: "b", Image: "b:1"}}}
		if all {
			e.built = nil // another run
		}
		err := e.job(lw, p).build(t.Context())
		return m.took(), err
	}
	// several at once say whose each line is, also the one without an end
	calls, err := build(false)
	if err != nil || !strings.Contains(calls, "build a") || !strings.Contains(calls, "build b") {
		t.Fatal(calls, err)
	}
	for _, l := range []string{"  [a] compiling\n", "  [a] a\n", "  [b] compiling\n", "  [b] b\n"} {
		if !strings.Contains(out.String(), l) {
			t.Errorf("no %q in\n%s", l, out)
		}
	}

	// in the same run, once
	if calls, _ := build(false); calls != "" {
		t.Errorf("built again: %q", calls)
	}
	e.built = nil

	m.fail["build b"] = errors.New("it does not compile")
	if _, err := build(true); err == nil || err.Error() != "b: it does not compile" {
		t.Errorf("got %v", err)
	}
}
