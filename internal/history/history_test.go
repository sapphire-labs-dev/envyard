package history

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/report"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

func TestHowARunEnds(t *testing.T) {
	for want, err := range map[string]error{Passed: nil, Cancelled: engine.ErrCancelled, Failed: context.DeadlineExceeded} {
		r := New("ui", Request{})
		if r.Finish(err); r.Status != want {
			t.Errorf("%v: %s", err, r.Status)
		}
	}
}

// past saves a run for each letter of each scenario.
func past(t *testing.T, s *Store, results map[string]string, failure string) {
	t.Helper()
	for i := 0; ; i++ {
		r := New("cli", Request{Kind: "test"})
		r.ID = time.Date(2026, 1, 1, 0, i, 0, 0, time.UTC).Format("20060102-150405.000")
		for _, name := range model.SortedKeys(results) {
			if i >= len(results[name]) {
				continue
			}
			c := Case{Key: "a.flowyard::" + name, Flow: "f", OK: results[name][i] != 'f', MS: 1000}
			if results[name][i] == 's' {
				c.MS = 9000
			}
			if !c.OK {
				r.Failed++
				c.Failures = []string{failure}
			}
			r.Cases = append(r.Cases, c)
		}
		if len(r.Cases) == 0 {
			return
		}
		r.Finish(nil)
		if err := s.Save(r); err != nil {
			t.Fatal(err)
		}
	}
}

func TestInsights(t *testing.T) {
	s := Open(t.TempDir())
	past(t, s, map[string]string{"flaky": "pfpfp", "broke": "pppff", "slow": "pppps", "fine": "ppppp"},
		`line 12: rows differ: $[0].id: expected "a", got 41 (got [{"id":41}])`)
	in := Open(s.root).Insights(nil) // another program reads it
	got := map[string]Scenario{}
	for _, sc := range in.Scenarios {
		got[strings.TrimPrefix(sc.Key, "a.flowyard::")] = sc
	}
	if f := got["flaky"]; !f.Flaky || f.Band != "high" || f.Results != "pfpfp" {
		t.Errorf("%+v", f)
	}
	if b := got["broke"]; b.Flaky || b.Slower {
		t.Errorf("something that broke is not flaky: %+v", b)
	}
	if !got["slow"].Slower || got["slow"].MedianMS != 1000 || got["fine"].Slower {
		t.Errorf("%+v", got)
	}
	if len(in.Causes) != 1 || in.Causes[0].Times != 4 || in.Causes[0].Category != "assertion" ||
		in.Causes[0].Signature != "rows differ: $[<n>].id: expected <text>, got <n>" {
		t.Errorf("%+v", in.Causes)
	}
	if in := s.Insights([]model.FailureRule{{Match: "rows", Cause: "data"}}); in.Causes[0].Category != "data" {
		t.Errorf("%+v", in.Causes)
	}
}

// When the cluster is down, every scenario fails: none of them is flaky.
func TestAnOutageIsNotFlaky(t *testing.T) {
	s := Open(t.TempDir())
	past(t, s, map[string]string{"a": "pfpfp", "b": "pfpfp", "c": "pfpfp"}, "the flow did not run: no disk")
	in := s.Insights(nil)
	if len(in.Scenarios) != 3 || in.Scenarios[0].Flaky || in.Scenarios[0].Results != "ppp" || in.Causes[0].Category != "infra" {
		t.Errorf("%+v", in)
	}
}

func TestOnlyTheFailedOnes(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "a.flowyard")
	text := "@flow('f')\n\nScenario: one\n  When [HTTP] GET /x inputs [a]\n  Then [a] [HTTP] responds 200\n\n" +
		"Scenario: two\n  When [HTTP] GET /x inputs [a]\n  Then [a] [HTTP] responds 200\n"
	if err := os.WriteFile(file, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	f, _ := flowyard.ParseFile(file)
	cat := &flowyard.Catalog{Flows: map[string]*flowyard.Flow{"f": {Name: "f", Files: []*flowyard.File{f}}}}
	s := Open(root)
	past(t, s, map[string]string{"one": "fp", "two": "pf", "gone": "ff"}, "x")
	only, flows, err := s.Choose(cat, []string{"f"}, Request{Failed: true})
	if err != nil || len(flows) != 1 {
		t.Fatal(flows, err)
	}
	if got := cat.Flows["f"].Only(only); got.Scenarios() != 1 || got.Files[0].Scenarios[0].Name != "two" {
		t.Errorf("%+v", got.Files)
	}
	past(t, s, map[string]string{"one": "ppp", "two": "ppp"}, "x")
	if _, flows, err := s.Choose(cat, []string{"f"}, Request{Failed: true}); err != nil || len(flows) != 0 {
		t.Error(flows, err)
	}
}

func TestStoreKeepsWhatItHas(t *testing.T) {
	s := Open(t.TempDir())
	r := New("ui", Request{Kind: "test"})
	s.Add(r)
	if s.Delete(r.ID) == nil {
		t.Error("a run that is going on cannot be deleted")
	}
	r.Finish(nil)
	if err := s.Save(r); err != nil {
		t.Fatal(err)
	}
	if got := s.Get(r.ID); got == nil || got.Status != Passed || len(s.List()) != 1 {
		t.Errorf("%+v", got)
	}
	if s.Get("../runs/"+r.ID) != nil {
		t.Error("only the runs that are there are files")
	}
	if err := s.Delete(r.ID); err != nil || len(s.List()) != 0 {
		t.Error(err, s.List())
	}
}

func TestBugReport(t *testing.T) {
	r := New("cli", Request{Kind: "test", Local: []string{"a=../a b"}, Tags: map[string]string{"": "main", "b": "1.2"}})
	view := report.Build(runner.Result{Failed: 1, Versions: map[string]map[string]runner.Version{"f": {"a": {Image: "a:1", Digest: "sha256:0123456789abcdef"}}},
		Cases: []runner.Case{{Flow: "f", File: "a.flowyard", Name: "one", Line: 3, Failures: []string{"line 5: got ```"},
			Steps:  []runner.StepResult{{Line: 5, Text: "Then x"}},
			Events: []runner.Event{{Kind: "http", From: "envyard", To: "a", Method: "GET", Path: "/x", Status: 500, Response: "boom"}}}}},
		report.Meta{})
	r.Report = &view
	text, ok := r.Bug("")
	for _, want := range []string{"# one fails", "````\nline 5: got ```\n````", "FAIL    5  Then x", "GET /x → 500", "boom", "`0123456789ab`",
		`envyard test --flow f --scenario one --local "a=../a b" --tag main --tag b=1.2`} {
		if !ok || !strings.Contains(text, want) {
			t.Errorf("no %q in\n%s", want, text)
		}
	}
	if _, ok := r.Bug("a.flowyard::other"); ok {
		t.Error("another scenario")
	}
}
