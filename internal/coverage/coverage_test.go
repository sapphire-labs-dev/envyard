package coverage

import (
	"path/filepath"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

func TestCoverage(t *testing.T) {
	root := filepath.Join("..", "..", "examples", "acme")
	lw, err := load.Workspace(filepath.Join(root, "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cat, err := flowyard.Load(lw, []string{root}, nil)
	if err != nil {
		t.Fatal(err)
	}
	res := runner.Result{
		Versions: map[string]map[string]runner.Version{"checkout": {"orders": {}}},
		Cases: []runner.Case{{Flow: "checkout", Events: []runner.Event{
			{Kind: "http", To: "orders", Method: "PATCH", Path: "/nowhere/1?x=2", Status: 418},
			{Kind: "http", To: "payments", Method: "POST", Path: "/payments", Status: 200}, // a mock here
			{Kind: "http", To: "orders", Method: "PATCH", Path: "/stubbed", Status: 200, Stubbed: true},
		}}},
	}
	seen := Observed(lw, res)
	if len(seen) != 1 || seen[0] != (Point{"orders", "http", "PATCH /nowhere/1", "418"}) {
		t.Fatalf("%+v", seen)
	}
	found, declared := false, 0
	for _, s := range Of(lw, cat, seen) {
		all, said, observed := s.Count()
		if declared += said; all == 0 || observed != 0 || s.Problem != "" {
			t.Errorf("%s: %d points, %d observed, %s", s.Name, all, observed, s.Problem)
		}
		for _, i := range s.Items {
			found = found || (i.Unknown && i.Observed && i.Point == seen[0])
		}
	}
	if !found || declared == 0 {
		t.Errorf("outside the contract: %v; declared: %d", found, declared)
	}
}
