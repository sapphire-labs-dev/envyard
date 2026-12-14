package engine

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

// A flow that does not get to run fails, and the next one still has its turn. These never reach the cluster.
func TestFlowsThatCannotRunFailWithoutStoppingTheRest(t *testing.T) {
	dir := filepath.Join("..", "..", "examples", "acme")
	lw, err := load.Workspace(filepath.Join(dir, "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cat, err := flowyard.Load(lw, []string{dir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	var failed int
	e := &Engine{Out: &out, OnEvent: func(ev Event) {
		if ev.Type == "progress" && ev.Progress.Status == runner.Failed {
			failed++
		}
	}}
	res, _, err := e.Test(t.Context(), lw, cat, []string{"checkout", "orders"}, TestOptions{Plan: plan.Options{Local: []string{"notifications"}}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Passed != 0 || res.Failed != 5 || len(res.Cases) != 5 || failed != 5 {
		t.Fatalf("result = %+v, %d updates", res, failed)
	}
	if last := res.Cases[4]; last.Flow != "orders" || !strings.Contains(last.Failures[0], "the flow did not run: --local notifications") {
		t.Errorf("last = %+v", last)
	}
	if n := strings.Count(out.String(), "did not run"); n != 2 {
		t.Errorf("output:\n%s", out.String())
	}

	if _, _, err := e.Test(t.Context(), lw, cat, []string{"nope"}, TestOptions{}); err == nil {
		t.Error("an unknown flow is a mistake in the command")
	}
}
