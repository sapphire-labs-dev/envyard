package flowyard_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

func TestManyStages(t *testing.T) {
	f, diags := flowyard.Parse("t.flowyard", `@flow('x')
@reset('flow')

Before Scenario:
  Wait until [a] [HTTP] GET /ready responds 200 matching "^(ok|up)$"

@settle('0s')
Scenario: first
  Given [HTTP] POST /x inputs [a] with { "n": 1 }
  Fault [b] delays 2s
  When [HTTP] POST /x inputs [a] with { "n": 2 }
  Then [a] [KAFKA_MESSAGE] outputs to (t) exactly 2 times with { "id": "$id" } as $msg
  Fault [b] ends
  Restart [a] with env { "MODE": "fast", "OLD": null }
  Wait until [a] [REDIS] key "order:$id" expires in 30d within 1h with { "id": "$id" }
  When [KAFKA_MESSAGE] inputs to (t) with $msg
    and { "status": { "code": 3 } }
    without ("debug", "a.b")
  Then [a] [METRICS] calls_total{path="/x", code="200"} increases by 2
  Then [a] [HTTP] GET /orders/$id?full=$filter responds 200 as $order
  Then [REDIS] no key "lock:*"
  Then [a] [HTTP] GET /y inputs [b] at most 1 times

@depends('first')
Scenario: second
  Given [REDIS] executes "SET 'a key' v"
  Given [REDIS] executes "SETEX k 60" with { "a": 1 }
  When [HTTP] GET /x inputs [a]
  Then not [REDIS] key "a key"
`)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	s := f.Scenarios[0]
	if len(s.Stages) != 2 || len(s.Stages[0].Setup) != 2 || len(s.Stages[1].Setup) != 3 || len(s.Stages[1].Thens) != 4 {
		t.Fatalf("stages = %+v", s.Stages)
	}
	if !f.ResetFlow || f.Reset || !s.Fixed || s.Settle != 0 || f.Scenarios[1].Fixed || len(s.Steps()) != 12 {
		t.Errorf("tags: %+v", s)
	}
	first := s.Stages[0].Thens[0]
	if first.Min != 2 || first.Max != 2 || first.As != "msg" || first.Topic != "t" {
		t.Errorf("then = %+v", first)
	}
	wait := s.Stages[1].Setup[2]
	if wait.Role != flowyard.Expectation || wait.Expiry.In != 30*24*time.Hour || wait.Expiry.Within != time.Hour || !reflect.DeepEqual(wait.Uses, []string{"id"}) {
		t.Errorf("wait = %+v", wait)
	}
	if got := wait.Fill(jsonmatch.Vars{"id": "7"}).RedisKey; got != "order:7" || wait.RedisKey != "order:$id" {
		t.Errorf("key = %q, %q", got, wait.RedisKey)
	}
	if w := s.Stages[1].When; w.From != "msg" || !reflect.DeepEqual(w.Without, []string{"debug", "a.b"}) || w.Body == nil {
		t.Errorf("when = %+v", w)
	}
	if m := s.Stages[1].Thens[0]; m.MetricName != "calls_total" || m.Labels["code"] != "200" || m.Value != 2 || m.Change != flowyard.IncreasesBy {
		t.Errorf("metric = %+v", m)
	}
	if got := s.Stages[1].Thens[1].Fill(jsonmatch.Vars{"id": "a/b"}).Path; got != "/orders/a%2Fb?full=$filter" {
		t.Errorf("path = %q", got)
	}
	second := f.Scenarios[1].Stages[0]
	if !reflect.DeepEqual(second.Setup[0].Args, []string{"SET", "a key", "v"}) || !second.Setup[1].HasBody || second.Thens[0].Max != 0 {
		t.Errorf("redis = %+v", second)
	}
	fl := flowOf(f)
	if _, redis := fl.Uses()["redis"]; !redis || fl.Entrypoint() != "a" {
		t.Errorf("uses = %v", fl.Uses())
	}
	only := fl.Only(func(_ *flowyard.File, s *flowyard.Scenario) bool { return s.Name == "second" })
	if only.Scenarios() != 2 || fl.Scenarios() != 2 {
		t.Error("the scenario that another depends on also runs")
	}
}

func TestExamplesRepeatTheScenario(t *testing.T) {
	const text = `@flow('x')

@timeout('3s')
Scenario: pays with <method>
  When [HTTP] POST /pay inputs [a] with { "method": "<method>", "amount": <amount> }
  Then [a] [HTTP] responds <status>

  Examples:
    | method | amount | status |
    # a comment
    | card   | 10     | 200    |
    | a\|b   | 0.5    | 422    |

Scenario: other
  When [HTTP] GET /x inputs [a]
  Then [a] [HTTP] responds <status>

Examples:
  | status |
  | 200 |
`
	f, diags := flowyard.Parse("dir/t.flowyard", text)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	var names []string
	for _, s := range f.Scenarios {
		names = append(names, s.Name)
	}
	if want := []string{"pays with card", "pays with a|b", "other (200)"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("names = %q", names)
	}
	s := f.Scenarios[1]
	if s.Line != 4 || s.Row != 12 || s.Timeout != 3*time.Second || s.Stages[0].When.Line != 5 || s.Stages[0].Thens[0].Status != 422 {
		t.Errorf("row = %+v", s)
	}

	c := &flowyard.Catalog{Flows: map[string]*flowyard.Flow{"x": flowOf(f)}}
	for pattern, want := range map[string]int{"pays with card": 1, "other": 1, "PAYS": 2, "pays*": 2, "t.flowyard:5": 2, "dir/t.flowyard:12": 1, "t.flowyard:16": 1} {
		sel, err := c.Select([]string{pattern})
		if err != nil {
			t.Errorf("%s: %v", pattern, err)
			continue
		}
		if got := c.Flows["x"].Only(sel).Scenarios(); got != want {
			t.Errorf("%s: %d scenarios, want %d", pattern, got, want)
		}
	}
	if _, err := c.Select([]string{"nothing"}); err == nil {
		t.Error("a name that no scenario has is an error")
	}

	for broken, want := range map[string]string{
		"  | card | 1 |\n": "has 2 value(s) and the table has 3",
		"":                 "Examples needs a table",
		"  | card | 1 | 200 |\n  | card | 2 | 200 |\n": "two rows make the same scenario name",
	} {
		src := "@flow('x')\n\nScenario: <m>\n  When [HTTP] GET /x inputs [a]\n  Then [a] [HTTP] responds 200\n\nExamples:\n  | m | n | s |\n" + broken
		_, diags := flowyard.Parse("t.flowyard", src)
		if len(diags) == 0 || !strings.Contains(diags[0].Msg, want) {
			t.Errorf("%q: %v, want %q", broken, diags, want)
		}
	}
}

func TestWhatDoesNotGoTogether(t *testing.T) {
	const when = "When [HTTP] GET /x inputs [a]\n  Then [a] [HTTP] responds 200\n  "
	for lines, want := range map[string]string{
		when + `Then not [a] [HTTP] GET /y inputs [b] exactly 1 times`:        "already says how many times",
		when + `Then [a] [SQL] query "SELECT 1" exactly 2 times`:              "are for the calls, messages and objects",
		when + `Then not [REDIS] key "k" as $x`:                               "nothing to keep in a variable",
		when + `Then [REDIS] key "k" expires soon`:                            "cannot understand",
		when + `Then [REDIS] key "k" expires in soon`:                         "'soon' is not a duration",
		when + `Then [REDIS] no key "k" with 1`:                               "'no key' has only the key",
		when + `Then [a] [METRICS] m increases by x`:                          "needs a number",
		when + `Then [a] [METRICS] m increases by 0`:                          "above 0",
		when + `Then [a] [METRICS] m{x=1} is 1`:                               "cannot understand the labels",
		when + `Then [a] [HTTP] POST /x responds 200`:                         "it has to be a GET",
		when + `Then [a] [HTTP] GET /x responds 200 matching "("`:             "invalid regular expression",
		when + `Then [a] [HTTP] GET /x responds 200 with $x`:                  "write it as a JSON string",
		when + `Fault [b] is unreachable`:                                     "comes after the last When",
		`Wait until [a] [HTTP] GET /y inputs [b]` + "\n  " + when:             "looks at what is there now",
		`Wait until [a] [METRICS] m does not change` + "\n  " + when:          "a metric changes after a When",
		`Given Restart [a]` + "\n  " + when:                                   "go by themselves",
		`Given [REDIS] executes "SUBSCRIBE c"` + "\n  " + when:                "does not work here",
		`Given [REDIS] executes "GET 'a"` + "\n  " + when:                     "is not closed",
		`Given [KAFKA_MESSAGE] inputs to (t) with $order` + "\n  " + when:     "$order has no value here",
		`Given [KAFKA_MESSAGE] inputs to (t) with $o plus {}` + "\n  " + when: "cannot understand 'plus {}'",
		`Given [HTTP] GET /x/${id} inputs [a]` + "\n  " + when:                "${id} is not captured above",
	} {
		_, diags := flowyard.Parse("t.flowyard", "@flow('x')\n\nScenario: s\n  "+lines+"\n")
		var msgs []string
		for _, d := range diags {
			msgs = append(msgs, d.Msg)
		}
		if !strings.Contains(strings.Join(msgs, "\n"), want) {
			t.Errorf("%s\n  got  %v\n  want %q", lines, msgs, want)
		}
	}
	_, diags := flowyard.Parse("t.flowyard", "@flow('x')\n\n@depends('later')\nScenario: s\n  "+when+"\n\nScenario: later\n  "+when)
	if len(diags) != 1 || !strings.Contains(diags[0].Msg, "no scenario with this name above") {
		t.Error(diags)
	}
}
