package history

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// window is how many of the last runs of a scenario are looked at.
const window = 30

// Insights is what the runs have in common.
type Insights struct {
	Runs      int        `json:"runs"` // that were looked at
	Scenarios []Scenario `json:"scenarios"`
	Causes    []Cause    `json:"causes"`
}

// Scenario is how a scenario has been doing.
type Scenario struct {
	Key     string `json:"key"`
	Flow    string `json:"flow"`
	Results string `json:"results"` // one letter for each run, the oldest first: p or f
	LastRun string `json:"lastRun"`
	// Flaky: it went from passing to failing, or back, more than once. Rate is how often it did.
	Flaky bool    `json:"flaky"`
	Rate  float64 `json:"rate"`
	Band  string  `json:"band,omitempty"` // "low", "medium" or "high"
	// Slower: the last time that it passed took much longer than it usually does.
	Slower   bool  `json:"slower"`
	LastMS   int64 `json:"lastMs"`
	MedianMS int64 `json:"medianMs"`
}

// Cause is a failure that happened to some scenarios, without what changes from one time to another.
type Cause struct {
	Signature string    `json:"signature"`
	Category  string    `json:"category"` // "infra", "test", "assertion" or one of the workspace
	Times     int       `json:"times"`
	Scenarios []string  `json:"scenarios"`
	Last      time.Time `json:"last"`
	LastRun   string    `json:"lastRun"`
	Example   string    `json:"example"`
}

// Insights looks at the last runs.
func (s *Store) Insights(rules []model.FailureRule) Insights {
	out := Insights{Scenarios: []Scenario{}, Causes: []Cause{}}
	type past struct {
		Scenario
		cases []Case // the newest first
	}
	byKey, causes := map[string]*past{}, map[string]*Cause{}
	for _, r := range s.Records() {
		if r.Status == Cancelled || r.Status == Running || len(r.Cases) == 0 {
			continue
		}
		if out.Runs++; out.Runs > 4*window {
			out.Runs--
			break
		}
		down := outage(r.Cases, rules)
		for _, c := range r.Cases {
			if !c.OK && len(c.Failures) > 0 {
				sign := signature(c.Failures[0])
				cause := causes[sign]
				if cause == nil {
					cause = &Cause{Signature: sign, Category: category(c.Failures[0], rules), Last: r.Started, LastRun: r.ID, Example: c.Failures[0]}
					causes[sign] = cause
				}
				cause.Times++
				if !slices.Contains(cause.Scenarios, c.Key) {
					cause.Scenarios = append(cause.Scenarios, c.Key)
				}
			}
			if down {
				continue // it says nothing of the scenario
			}
			p := byKey[c.Key]
			if p == nil {
				p = &past{Scenario: Scenario{Key: c.Key, Flow: c.Flow, LastRun: r.ID}}
				byKey[c.Key] = p
			}
			if len(p.cases) < window {
				p.cases = append(p.cases, c)
			}
		}
	}
	for _, key := range model.SortedKeys(byKey) {
		p := byKey[key]
		p.Scenario.judge(p.cases)
		out.Scenarios = append(out.Scenarios, p.Scenario)
	}
	for _, sign := range model.SortedKeys(causes) {
		out.Causes = append(out.Causes, *causes[sign])
	}
	slices.SortStableFunc(out.Causes, func(a, b Cause) int { return b.Times - a.Times })
	return out
}

// judge looks at the runs of a scenario, the newest first.
func (s *Scenario) judge(cases []Case) {
	changes := 0
	var passed []int64
	for i, c := range cases {
		letter := "f"
		if c.OK {
			letter = "p"
			passed = append(passed, c.MS)
		}
		s.Results = letter + s.Results
		if i > 0 && c.OK != cases[i-1].OK {
			changes++
		}
	}
	if changes > 1 { // once is something that broke, or that was fixed
		s.Flaky, s.Rate, s.Band = true, float64(changes)/float64(len(cases)-1), "low"
		if s.Rate >= 0.5 {
			s.Band = "high"
		} else if s.Rate >= 0.2 {
			s.Band = "medium"
		}
	}
	if len(passed) == 0 {
		return
	}
	s.LastMS = passed[0]
	if before := slices.Clone(passed[1:]); len(before) >= 3 {
		slices.Sort(before)
		s.MedianMS = before[len(before)/2]
		s.Slower = cases[0].OK && s.LastMS > s.MedianMS*3/2 && s.LastMS-s.MedianMS > 500
	}
}

// outage tells whether a run failed for reasons that are not of its scenarios.
func outage(cases []Case, rules []model.FailureRule) bool {
	n := 0
	for _, c := range cases {
		if !c.OK && len(c.Failures) > 0 && category(c.Failures[0], rules) == "infra" {
			n++
		}
	}
	return n >= 3 && 2*n >= len(cases)
}

var categories = []struct {
	name  string
	match *regexp.Regexp
}{
	{"infra", regexp.MustCompile(`(?i)^the flow did not run|^reset:|^restoring |connection refused|connection reset|no such host|i/o timeout|deadline exceeded|unexpected EOF|is not ready`)},
	{"test", regexp.MustCompile(`(?i)^not run: it depends on|not checked: it needs|syntax error|set 'metrics:|^Before (Flow|Scenario) `)},
	{"assertion", regexp.MustCompile(`^line \d+: |^When \(line `)},
}

// category is the kind of a failure. The rules of the workspace go first.
func category(failure string, rules []model.FailureRule) string {
	for _, r := range rules {
		if re, err := regexp.Compile(r.Match); err == nil && re.MatchString(failure) { // Validate says which are wrong
			return r.Cause
		}
	}
	for _, c := range categories {
		if c.match.MatchString(failure) {
			return c.name
		}
	}
	return "unknown"
}

var (
	linePrefix = regexp.MustCompile(`^(line \d+: |When \(line \d+\): )`)
	details    = regexp.MustCompile(` \(got .*$|; closest:.*$|; it received: .*$`)
	variable   = []struct {
		match *regexp.Regexp
		to    string
	}{
		{regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F-]{22,}`), "<id>"},
		{regexp.MustCompile(`\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d\S*`), "<time>"},
		{regexp.MustCompile(`\d+\.\d+\.\d+\.\d+(:\d+)?`), "<address>"},
		{regexp.MustCompile(`"[^"]*"`), "<text>"},
		{regexp.MustCompile(`\b[0-9a-f]{8,}\b`), "<id>"},
		{regexp.MustCompile(`\d+(\.\d+)?`), "<n>"},
	}
)

// signature is a failure without its ids, numbers, times and texts.
func signature(failure string) string {
	s, _, _ := strings.Cut(linePrefix.ReplaceAllString(failure, ""), "\n")
	s = details.ReplaceAllString(s, "")
	for _, v := range variable {
		s = v.match.ReplaceAllString(s, v.to)
	}
	if r := []rune(s); len(r) > 200 {
		s = string(r[:200]) + "…"
	}
	return strings.TrimSpace(s)
}

// Letters shows the results of a scenario, for a terminal.
func (s Scenario) Letters() string {
	return strings.NewReplacer("p", ".", "f", "x").Replace(s.Results)
}

// String says how a scenario is doing, in a line.
func (s Scenario) String() string {
	switch {
	case s.Flaky:
		return fmt.Sprintf("%s  %s  (flaky, %s: it changed in %.0f%% of its runs)", s.Letters(), s.Key, s.Band, 100*s.Rate)
	case s.Slower:
		return fmt.Sprintf("%s  (%.1fs; it usually takes %.1fs)", s.Key, float64(s.LastMS)/1000, float64(s.MedianMS)/1000)
	}
	return s.Letters() + "  " + s.Key
}
