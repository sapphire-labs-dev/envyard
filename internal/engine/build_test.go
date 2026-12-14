package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
)

func TestBuilds(t *testing.T) {
	e, m, lw, _, out := setUp(t)
	build := func(all bool) (string, error) {
		e.built = nil // another run
		out.Reset()
		p := &plan.Plan{Services: []plan.Service{{Name: "a", Image: "a:1"}, {Name: "b", Image: "b:1"}}}
		err := e.job(lw, p).build(t.Context(), all)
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

	// only what is known to be the same is not built again
	a := lw.Services["a"]
	a.Manifest.Image.Build = &model.Build{Type: "jib"}
	if err := os.WriteFile(filepath.Join(a.Dir, "pom.xml"), []byte("<project><version>1-SNAPSHOT</version></project>"), 0o644); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"build a\nbuild b", "build b", "build b"} {
		calls, err := build(false)
		if calls == "build b\nbuild a" {
			calls = "build a\nbuild b"
		}
		if err != nil || calls != want {
			t.Errorf("%d: %q %v", i, calls, err)
		}
	}
	if calls, _ := build(true); !strings.Contains(calls, "build a") {
		t.Errorf("--rebuild: %q", calls)
	}
	m.ids["a:1"] = "somebody else's"
	if calls, _ := build(false); !strings.Contains(calls, "build a") {
		t.Errorf("another image with the same name: %q", calls)
	}

	m.fail["build b"] = errors.New("it does not compile")
	if _, err := build(true); err == nil || err.Error() != "b: it does not compile" {
		t.Errorf("got %v", err)
	}
}
