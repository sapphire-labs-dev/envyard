package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

func TestStagesShareTheirVariables(t *testing.T) {
	a := happyAgent()
	a.messages["payment-processed"][0].Value = `{"paymentId":"p-1","debug":true,"lines":[{"a":1,"b":2}],"status":"APPROVED"}`
	var restarted []string
	res, out := runWith(t, a, `@flow('checkout')

Scenario: two stages
  Mock [inventory] [HTTP] GET /inventory/SKU-1 responds 200 with { "available": 1 }
  When [HTTP] GET /orders inputs [gateway]
  Then [payments] [KAFKA_MESSAGE] outputs to (payment-processed) with { "paymentId": "$id" } as $msg
  Fault [inventory] delays 2s
  Fault [inventory] responds 503 with { "id": "$id" }
  Restart [orders] with env { "MODE": "$id", "OLD": null }
  Given [HTTP] GET /orders/$id inputs [gateway] headers { "X": "$id" }
  When [HTTP] POST /again inputs [gateway] with $msg and { "status": "AGAIN" } without ("debug", "lines.b")
  Then [gateway] [HTTP] responds 200 with { "via": "$via" }
`, func(r *Runner) {
		r.Restart = func(_ context.Context, s string, env map[string]*string) error {
			restarted = append(restarted, fmt.Sprint(s, " ", *env["MODE"], " ", env["OLD"] == nil))
			return nil
		}
	})
	if res.Passed != 1 {
		t.Fatal(out)
	}
	last := a.actions[len(a.actions)-1]
	if got := string(last.Body); got != `{"lines":[{"a":1}],"paymentId":"p-1","status":"AGAIN"}` {
		t.Errorf("body = %s", got)
	}
	if g := a.actions[1]; g.Path != "/orders/p-1" || g.Headers["X"] != "p-1" {
		t.Errorf("given = %+v", g)
	}
	calls := strings.Join(a.calls, "|")
	for _, want := range []string{"fault inventory 503 2000ms false", "fault inventory 0 0ms false", "stubs inventory [GET /inventory/SKU-1 200 {\"available\":1}]"} {
		if !strings.Contains(calls, want) {
			t.Errorf("%s is not in %s", want, calls)
		}
	}
	if strings.Count(calls, "clear") != 2 || fmt.Sprint(restarted) != "[orders p-1 true]" {
		t.Errorf("calls = %s; restarted = %v", calls, restarted)
	}
	var roles []string
	for _, s := range res.Cases[0].Steps {
		roles = append(roles, s.Role)
	}
	if got := strings.Join(roles, " "); got != "mock when then fault fault restart given when then" {
		t.Errorf("roles = %s", got)
	}
}

func TestAFailedStageEndsTheScenario(t *testing.T) {
	res, out := run(t, happyAgent(), `@flow('checkout')

Scenario: a
  When [HTTP] GET /orders inputs [gateway]
  Then [gateway] [HTTP] responds 201
  When [HTTP] GET /orders inputs [gateway]
  Then [gateway] [HTTP] responds 200

@depends('a')
Scenario: b
  When [HTTP] GET /orders inputs [gateway]
  Then [gateway] [HTTP] responds 200
`)
	if res.Failed != 2 || !strings.Contains(out, "it depends on 'a', which did not pass") {
		t.Fatal(out)
	}
	steps := res.Cases[0].Steps
	if len(steps) != 4 || steps[1].OK || steps[1].Skipped || !steps[2].Skipped || !steps[3].Skipped {
		t.Errorf("steps = %+v", steps)
	}
}

func TestHowManyTimes(t *testing.T) {
	for line, want := range map[string]string{
		`exactly 2 times with { "id": "$id" }`:  "",
		`exactly 1 times with { "id": "1" }`:    "",
		`at least 2 times`:                      "",
		`at most 2 times`:                       "",
		`at most 0 times with { "id": "9" }`:    "",
		`at most 1 times`:                       "published to (payment-processed) 2 times, expected at most 1",
		`exactly 1 times with { "id": "$id" }`:  "2 times, expected exactly 1",
		`exactly 3 times`:                       "it happened 2 times, expected exactly 3",
		`at least 3 times with { "id": "$id" }`: "it happened 2 times, expected at least 3",
	} {
		a := happyAgent()
		a.messages["payment-processed"] = []agentapi.Message{{Value: `{"id":"1"}`}, {Value: `{"id":"2"}`}}
		res, out := run(t, a, "@flow('checkout')\n\nScenario: a\n  When [HTTP] GET /orders inputs [gateway]\n  Then [payments] [KAFKA_MESSAGE] outputs to (payment-processed) "+line+"\n")
		if (want == "") != (res.Passed == 1) || !strings.Contains(out, want) {
			t.Errorf("%s: want %q\n%s", line, want, out)
		}
	}
}

func TestRedisKeys(t *testing.T) {
	keys := []agentapi.RedisKey{
		{Name: "order:1", Type: "string", TTLMS: 3_590_000, Value: `{"id":1}`},
		{Name: "order:2", Type: "hash", TTLMS: -1, Value: map[string]string{"qty": "2", "name": "x"}},
		{Name: "order:3", Type: "set", TTLMS: -1, Value: []string{"a", "b"}},
	}
	for line, want := range map[string]string{
		`Then [REDIS] key "order:*" with { "id": 1 }`:                "",
		`Then [REDIS] key "order:1" expires in 1h`:                   "",
		`Then [REDIS] key "order:2" never expires with { "qty": 2 }`: "",
		`Then [REDIS] key "order:3" with ["b", "a"]`:                 "",
		`Then [REDIS] no key "lock:*"`:                               "",
		`Then not [REDIS] key "lock:*"`:                              "",
		`Then [REDIS] key "order:1" expires in 30d within 1h`:        "expires in 59m50s, expected in 720h0m0s",
		`Then [REDIS] key "order:1" never expires`:                   "expected never",
		`Then [REDIS] key "order:2" with { "qty": 3 }`:               "order:2 differs",
		`Then [REDIS] key "lock:1"`:                                  "there are: order:1",
		`Then [REDIS] no key "order:*"`:                              `the Redis key "order:1" is still there`,
		`Then not [REDIS] key "order:*"`:                             "but the scenario says it must not",
	} {
		a := happyAgent()
		a.redis = func(req agentapi.RedisRequest) (res agentapi.RedisResult) {
			for _, k := range keys {
				if req.Pattern == k.Name || (strings.HasSuffix(req.Pattern, "*") && strings.HasPrefix(k.Name, strings.TrimSuffix(req.Pattern, "*"))) {
					res.Keys = append(res.Keys, k)
				}
			}
			if len(res.Keys) == 0 {
				res.Others = []string{"order:1"}
			}
			return res
		}
		res, out := run(t, a, "@flow('checkout')\n\nScenario: a\n  Given [REDIS] executes \"SETEX k 60\" with { \"a\": 1 }\n  When [HTTP] GET /orders inputs [gateway]\n  "+line+"\n")
		if (want == "") != (res.Passed == 1) || !strings.Contains(out, want) {
			t.Errorf("%s: want %q\n%s", line, want, out)
		}
		if calls := strings.Join(a.calls, "|"); !strings.Contains(calls, `redis SETEX k 60 {"a":1}`) {
			t.Error(calls)
		}
	}
}

func TestMetricsAndEndpoints(t *testing.T) {
	for line, want := range map[string]string{
		`Then [orders] [METRICS] calls_total{code="200"} increases by 2`:       "",
		`Then [orders] [METRICS] calls_total increases by 2`:                   "",
		`Then [orders] [METRICS] errors_total does not change`:                 "",
		`Then [orders] [METRICS] calls_total{code="500"} is 1`:                 "",
		`Then [orders] [METRICS] calls_total is at least 4 as $n`:              "",
		`Then [orders] [METRICS] calls_total increases by 1`:                   "changed by 2 (2 -> 4), expected 1",
		`Then [orders] [METRICS] calls_total increases by 3`:                   "changed by 2 (2 -> 4), expected 3",
		`Then [orders] [METRICS] calls_total{code="404"} is 1`:                 "no series with these labels",
		`Then [orders] [METRICS] calls is 1`:                                   "but there is calls_total",
		`Then [orders] [HTTP] GET /store responds 200 matching "qty.*3"`:       "",
		`Then [orders] [HTTP] GET /store responds 200 with { "qty": 3 } as $s`: "",
		`Then [orders] [HTTP] GET /store responds 200 with { "qty": 4 }`:       "response differs",
		`Then [orders] [HTTP] GET /store responds 404`:                         "responded 200, expected 404",
	} {
		a := happyAgent()
		before := a.onHTTP
		calls := 1
		a.onHTTP = func(act agentapi.HTTPAction) agentapi.HTTPResult {
			switch {
			case act.Service == "orders-real" && act.Path == "/metrics":
				return agentapi.HTTPResult{Status: 200, Body: fmt.Sprintf("# HELP x\ncalls_total{code=\"200\",path=\"/a}\"} %d 17000\ncalls_total{code=\"500\"} 1\n", calls)}
			case act.Service == "orders-real":
				return agentapi.HTTPResult{Status: 200, Body: `{"qty":3}`}
			}
			calls = 3
			return before(act)
		}
		res, out := run(t, a, "@flow('checkout')\n\nScenario: a\n  When [HTTP] GET /orders inputs [gateway]\n  "+line+"\n")
		if (want == "") != (res.Passed == 1) || !strings.Contains(out, want) {
			t.Errorf("%s: want %q\n%s", line, want, out)
		}
	}
}

func TestWaitUntil(t *testing.T) {
	a := happyAgent()
	n := 0
	a.onHTTP = func(act agentapi.HTTPAction) agentapi.HTTPResult {
		if n++; act.Service == "orders-real" && n < 3 {
			return agentapi.HTTPResult{Status: 503}
		}
		return agentapi.HTTPResult{Status: 200, Body: `{"version":"v7"}`}
	}
	const src = `@flow('checkout')

Before Flow:
  Wait until [orders] [HTTP] GET /ready responds 200 with { "version": "$v" }

Scenario: a
  When [HTTP] GET /orders?v=$v inputs [gateway]
  Then [gateway] [HTTP] responds 200
`
	if res, out := run(t, a, src); res.Passed != 1 || a.actions[3].Path != "/orders?v=v7" {
		t.Errorf("%s\n%+v", out, a.actions)
	}
	if res, out := run(t, a, strings.Replace(src, "Before Flow", "Before Scenario", 1)); res.Passed != 1 {
		t.Error(out)
	}
	a.onHTTP = func(agentapi.HTTPAction) agentapi.HTTPResult { return agentapi.HTTPResult{Status: 503} }
	if _, out := run(t, a, strings.Replace(src, "Before Flow", "Before Scenario", 1)); !strings.Contains(out, "Before Scenario line 4: after 300ms, GET /ready of [orders] responded 503") {
		t.Error(out)
	}
}

// Without @settle, Then not stops watching when the services have nothing more to do.
func TestSettlesWhenIdle(t *testing.T) {
	for name, c := range map[string]struct {
		fixed, busy bool
		min, max    time.Duration
	}{
		"idle":    {false, false, idle, 2 * time.Second},
		"busy":    {false, true, 2 * time.Second, time.Minute},
		"@settle": {true, false, 2 * time.Second, time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a := happyAgent()
			a.activity = func() agentapi.Activity { return agentapi.Activity{Busy: c.busy, Seen: 4} }
			stage := flowyard.Stage{When: &flowyard.Step{Kind: flowyard.HTTPRequest, Target: "gateway", Method: "GET", Path: "/"},
				Thens: []flowyard.Step{{Kind: flowyard.HTTPRequest, Service: "gateway", Target: "orders", Method: "GET", Path: "/none", Negated: true}}}
			s := &flowyard.Scenario{Timeout: 10 * time.Second, Settle: 2 * time.Second, Fixed: c.fixed, Stages: []flowyard.Stage{stage}}
			r := &Runner{LW: mustLoad(t), Agent: a, Poll: 20 * time.Millisecond}
			tr := newTrial(r, s, &s.Stages[0], &Case{}, jsonmatch.Vars{})
			tr.trigger()
			if err := tr.watch(t.Context()); err != nil {
				t.Fatal(err)
			}
			if took := time.Since(tr.start); took < c.min || took > c.max {
				t.Errorf("took %s", took)
			}
		})
	}
}

func TestChangesDoNotReachTheVariable(t *testing.T) {
	vars := jsonmatch.Vars{"m": map[string]any{"a": map[string]any{"b": json.Number("1"), "c": "x"}}}
	st := ready(flowyard.Step{From: "m", HasBody: true, Body: map[string]any{"a": map[string]any{"b": "2"}}, Without: []string{"a.c", "z.y"}}, vars)
	if got := jsonmatch.Text(st.Body); got != `{"a":{"b":"2"}}` {
		t.Errorf("body = %s", got)
	}
	if got := jsonmatch.Text(vars["m"]); got != `{"a":{"b":1,"c":"x"}}` {
		t.Errorf("variable = %s", got)
	}
}

// Then still is about what is there from the start to the end.
func TestThenStill(t *testing.T) {
	for name, c := range map[string]struct {
		rows [][]map[string]any // of each look; the last one stays
		want string
	}{
		"stays":    {[][]map[string]any{{{"n": 1}}}, ""},
		"goes":     {[][]map[string]any{{{"n": 1}}, {}}, "it has to be there until the end"},
		"is late":  {[][]map[string]any{{}, {{"n": 1}}}, "it has to be there until the end"},
		"comes in": {[][]map[string]any{{{"n": 2}}}, "it has to be there until the end"},
	} {
		a := &looks{fakeAgent: happyAgent(), rows: c.rows}
		res, out := runOn(t, a, "@flow('checkout')\n\nScenario: a\n  When [HTTP] GET /orders inputs [gateway]\n  Then still [orders] [SQL] query \"SELECT n\" with [{ \"n\": 1 }]\n")
		if (c.want == "") != (res.Passed == 1) || !strings.Contains(out, c.want) {
			t.Errorf("%s: want %q\n%s", name, c.want, out)
		}
	}
}

// looks answers each query with the next rows.
type looks struct {
	*fakeAgent
	rows [][]map[string]any
}

func (l *looks) SQL(agentapi.SQLRequest) (agentapi.SQLResult, error) {
	now := l.rows[0]
	if len(l.rows) > 1 {
		l.rows = l.rows[1:]
	}
	return agentapi.SQLResult{Rows: now}, nil
}

func TestExactObjects(t *testing.T) {
	for body, want := range map[string]string{
		`with { "items": { "A": 1 } }`:                 "",
		`with exactly { "items": { "A": 1, "B": 2 } }`: "",
		`with { "items": { "$exactly": { "A": 1 } } }`: "should not be there: 'B'",
		`with exactly { "items": { "A": 1 } }`:         "$.items: 1 field(s) that should not be there: 'B'",
		`with exactly {}`:                              "should not be there: 'items'",
	} {
		a := happyAgent()
		a.messages["payment-processed"] = []agentapi.Message{{Value: `{"items":{"A":1,"B":2}}`}}
		res, out := run(t, a, "@flow('checkout')\n\nScenario: a\n  When [HTTP] GET /orders inputs [gateway]\n  Then [payments] [KAFKA_MESSAGE] outputs to (payment-processed) "+body+"\n")
		if (want == "") != (res.Passed == 1) || !strings.Contains(out, want) {
			t.Errorf("%s: want %q\n%s", body, want, out)
		}
	}
}
