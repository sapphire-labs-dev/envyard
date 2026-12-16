package runner

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// fakeAgent simulates the cluster: the trigger produces some records/messages.
type fakeAgent struct {
	onHTTP   func(a agentapi.HTTPAction) agentapi.HTTPResult
	httpErr  error // HTTP actions fail with it
	actions  []agentapi.HTTPAction
	mocks    [][]agentapi.KafkaMock
	records  map[string][]agentapi.Record
	messages map[string][]agentapi.Message
	rows     map[string][]map[string]any // SQL -> rows
	calls    []string

	objects   map[string][]agentapi.Object  // S3 bucket -> objects
	sent      map[string][]agentapi.Message // RabbitMQ and SQS: broker -> messages
	documents map[string][]json.RawMessage  // MongoDB collection -> documents

	redis    func(agentapi.RedisRequest) agentapi.RedisResult
	activity func() agentapi.Activity
	waited   agentapi.ResetResult
}

func (f *fakeAgent) Redis(req agentapi.RedisRequest) (agentapi.RedisResult, error) {
	f.calls = append(f.calls, "redis "+strings.Join(append(req.Args, req.Pattern), " "))
	if f.redis == nil {
		return agentapi.RedisResult{}, nil
	}
	return f.redis(req), nil
}
func (f *fakeAgent) Fault(svc string, fault agentapi.Fault) error {
	f.calls = append(f.calls, fmt.Sprintf("fault %s %d %dms %v", svc, fault.Status, fault.DelayMS, fault.Unreachable))
	return nil
}
func (f *fakeAgent) Activity(agentapi.ActivityRequest) (agentapi.Activity, error) {
	if f.activity == nil {
		return agentapi.Activity{}, nil
	}
	return f.activity(), nil
}

func (f *fakeAgent) Stubs(svc string, stubs []agentapi.Stub) error {
	var parts []string
	for _, s := range stubs {
		parts = append(parts, fmt.Sprintf("%s %s %d %s", s.Method, s.Path, s.Status, s.Body))
	}
	f.calls = append(f.calls, "stubs "+svc+" ["+strings.Join(parts, "; ")+"]")
	return nil
}
func (f *fakeAgent) SQL(req agentapi.SQLRequest) (agentapi.SQLResult, error) {
	f.calls = append(f.calls, "sql "+req.URL+" "+req.SQL)
	return agentapi.SQLResult{Rows: f.rows[req.SQL]}, nil
}
func (f *fakeAgent) Mongo(req agentapi.MongoRequest) (agentapi.MongoResult, error) {
	f.calls = append(f.calls, "mongo "+req.URL+" ("+req.Collection+") "+req.Document)
	return agentapi.MongoResult{Documents: f.documents[req.Collection]}, nil
}
func (f *fakeAgent) Send(broker string, a agentapi.ProduceAction) error {
	f.calls = append(f.calls, fmt.Sprintf("send %s %s %v %s", broker, a.Topic, a.Headers, a.Value))
	return nil
}
func (f *fakeAgent) MarkBroker(broker string) error {
	f.calls = append(f.calls, "mark "+broker)
	return nil
}
func (f *fakeAgent) Sent(broker string) ([]agentapi.Message, error) {
	return slices.Clone(f.sent[broker]), nil
}
func (f *fakeAgent) PutObject(o agentapi.PutObject) error {
	f.calls = append(f.calls, fmt.Sprintf("put %s/%s %s %v %s", o.Bucket, o.Key, o.ContentType, o.Headers, o.Body))
	return nil
}
func (f *fakeAgent) PutFile(o agentapi.PutObject, file string) error {
	f.calls = append(f.calls, fmt.Sprintf("put %s/%s %s %v from %s", o.Bucket, o.Key, o.ContentType, o.Headers, filepath.Base(file)))
	return nil
}
func (f *fakeAgent) MarkBuckets(buckets []string) error {
	f.calls = append(f.calls, "mark buckets "+strings.Join(buckets, ","))
	return nil
}
func (f *fakeAgent) Objects(bucket, key string) ([]agentapi.Object, error) {
	var out []agentapi.Object
	for _, o := range f.objects[bucket] {
		if model.Matches(key, o.Key) {
			out = append(out, o)
		}
	}
	return out, nil
}
func (f *fakeAgent) Reset(req agentapi.ResetRequest) (agentapi.ResetResult, error) {
	f.calls = append(f.calls, fmt.Sprintf("reset pg=%d redis=%s kafka=%v", len(req.Databases), req.Redis, req.Kafka))
	return f.waited, nil
}

func (f *fakeAgent) HTTP(a agentapi.HTTPAction) (agentapi.HTTPResult, error) {
	f.calls = append(f.calls, "http "+a.Method+" "+a.Service+a.Path)
	f.actions = append(f.actions, a)
	if f.httpErr != nil {
		return agentapi.HTTPResult{}, f.httpErr
	}
	return f.onHTTP(a), nil
}
func (f *fakeAgent) Produce(a agentapi.ProduceAction) error {
	f.calls = append(f.calls, "produce "+a.Topic)
	return nil
}
func (f *fakeAgent) RawTopics(map[string]agentapi.Schema) error { return nil }

func (f *fakeAgent) KafkaMocks(mocks []agentapi.KafkaMock) error {
	f.calls = append(f.calls, fmt.Sprintf("kafka mocks %d", len(mocks)))
	f.mocks = append(f.mocks, mocks)
	return nil
}
func (f *fakeAgent) Mark(topics []string) error {
	f.calls = append(f.calls, "mark "+strings.Join(topics, ","))
	return nil
}
func (f *fakeAgent) Messages(topic string) ([]agentapi.Message, error) { return f.messages[topic], nil }
func (f *fakeAgent) Records(svc string) ([]agentapi.Record, error)     { return f.records[svc], nil }
func (f *fakeAgent) Clear([]string) error {
	f.calls = append(f.calls, "clear")
	return nil
}

const flow = `@flow('checkout')

Before Flow:
  [HTTP] PUT /inventory/SKU-1 inputs [inventory] with { "available": 10, "unitPrice": 19.90 }

Scenario: approved
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1", "quantity": 2 }
  Then [gateway] [HTTP] POST /orders inputs [orders] with { "sku": "SKU-1" }
  Then [orders] [HTTP] POST /payments inputs [payments] with { "amount": 39.80 }
  Then [payments] [KAFKA_MESSAGE] outputs to (payment-processed) with { "status": "APPROVED", "paymentId": "*" }
  Then [gateway] [HTTP] responds 200 with { "order": { "status": "CONFIRMED" } }
`

func run(t *testing.T, agent *fakeAgent, src string) (Result, string) {
	t.Helper()
	return runWith(t, agent, src, nil)
}

func runOn(t *testing.T, agent Agent, src string) (Result, string) {
	t.Helper()
	return runWith(t, agent, src, nil)
}

func runWith(t *testing.T, agent Agent, src string, setup func(*Runner)) (Result, string) {
	t.Helper()
	lw := mustLoad(t)
	f, diags := flowyard.Parse("t.flowyard", src)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	for i := range f.Scenarios {
		f.Scenarios[i].Timeout = 300 * time.Millisecond
		f.Scenarios[i].Settle = 100 * time.Millisecond
	}
	var out bytes.Buffer
	r := &Runner{LW: lw, Agent: agent, Out: &out, Recorded: []string{"gateway", "orders", "payments", "inventory"},
		Poll: 50 * time.Millisecond, Reset: agentapi.ResetRequest{Databases: []string{"pg"}, Redis: "redis:6379", Kafka: true}}
	if setup != nil {
		setup(r)
	}
	res := r.RunFlow(t.Context(), &flowyard.Flow{Name: f.Flow, Files: []*flowyard.File{f}})
	return res, out.String()
}

func happyAgent() *fakeAgent {
	return &fakeAgent{
		onHTTP: func(a agentapi.HTTPAction) agentapi.HTTPResult {
			if a.Service == "gateway" {
				return agentapi.HTTPResult{Status: 200, Body: `{"via":"gateway","order":{"id":7,"status":"CONFIRMED","amount":39.8}}`}
			}
			return agentapi.HTTPResult{Status: 200, Body: `{}`}
		},
		records: map[string][]agentapi.Record{
			"orders":   {{Method: "POST", Path: "/orders", Caller: "gateway", RequestBody: `{"sku":"SKU-1","quantity":2}`}},
			"payments": {{Method: "POST", Path: "/payments", Caller: "orders", RequestBody: `{"orderRef":"SKU-1","amount":39.8}`}},
		},
		messages: map[string][]agentapi.Message{
			"payment-processed": {{Value: `{"paymentId":"p-1","orderRef":"SKU-1","amount":39.8,"status":"APPROVED"}`}},
		},
	}
}

func TestHappyPath(t *testing.T) {
	a := happyAgent()
	res, out := run(t, a, flow)
	if res.Passed != 1 || res.Failed != 0 {
		t.Fatalf("result %+v\n%s", res, out)
	}
	// hook, then clear + mark before the trigger
	want := []string{"http PUT inventory/inventory/SKU-1", "clear", "mark payment-processed", "http POST gateway/checkout"}
	if strings.Join(a.calls, "|") != strings.Join(want, "|") {
		t.Fatalf("calls = %v", a.calls)
	}
}

func TestFailuresExplainWhatHappened(t *testing.T) {
	a := happyAgent()
	a.records["payments"][0].Caller = "gateway"                                        // wrong caller
	a.records["orders"][0].RequestBody = `{"sku":"SKU-9","quantity":2}`                // wrong body
	a.messages["payment-processed"][0].Value = `{"paymentId":"p","status":"DECLINED"}` // wrong status
	res, out := run(t, a, flow)
	if res.Failed != 1 {
		t.Fatalf("result %+v\n%s", res, out)
	}
	for _, s := range []string{
		`$.sku: expected "SKU-1", got "SKU-9"`,
		"came from [gateway], not [orders]",
		`$.status: expected "APPROVED", got "DECLINED"`,
		"waited 300ms",
	} {
		if !strings.Contains(out, s) {
			t.Errorf("output missing %q:\n%s", s, out)
		}
	}
	if strings.Contains(out, "responds") {
		t.Errorf("responds check should have passed:\n%s", out)
	}
}

func TestNothingHappened(t *testing.T) {
	a := happyAgent()
	a.records = map[string][]agentapi.Record{}
	a.messages = map[string][]agentapi.Message{}
	a.onHTTP = func(agentapi.HTTPAction) agentapi.HTTPResult {
		return agentapi.HTTPResult{Status: 409, Body: `{"error":"x"}`}
	}
	_, out := run(t, a, flow)
	// the Before Flow PUT failing (409) stops the scenario with a clear message
	if !strings.Contains(out, "Before Flow failed") {
		t.Fatalf("output:\n%s", out)
	}
}

func TestNoRequestsAndNoMessages(t *testing.T) {
	a := happyAgent()
	a.records = map[string][]agentapi.Record{}
	a.messages = map[string][]agentapi.Message{}
	_, out := run(t, a, flow)
	for _, s := range []string{"received no requests after the trigger", "nothing was published after the trigger"} {
		if !strings.Contains(out, s) {
			t.Errorf("output missing %q:\n%s", s, out)
		}
	}
}

func TestSamePath(t *testing.T) {
	if !samePath("/inventory/SKU-1", "/inventory/SKU-1?x=1") || samePath("/a?x=1", "/a?x=2") || samePath("/a", "/b") {
		t.Fatal("samePath")
	}
}

const phase2 = `@flow('checkout')
@reset

Scenario: declined payment
  Mock [payments] [HTTP] POST /payments responds 402 with { "status": "DECLINED" }
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1", "quantity": 2 }
  Then not [payments] [KAFKA_MESSAGE] outputs to (payment-processed)
  Then [orders] [SQL] query "SELECT status FROM orders" with { "status": "REJECTED" }

Scenario: no stubs left
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1", "quantity": 2 }
  Then [orders] [SQL] query "SELECT count(*) AS n FROM orders" with [ { "n": 1 } ]
`

func TestMocksResetSQLAndNegatives(t *testing.T) {
	a := happyAgent()
	a.messages = map[string][]agentapi.Message{}
	a.rows = map[string][]map[string]any{
		"SELECT status FROM orders":        {{"status": "CONFIRMED"}, {"status": "REJECTED"}},
		"SELECT count(*) AS n FROM orders": {{"n": 1}},
	}
	res, out := run(t, a, phase2)
	if res.Passed != 2 {
		t.Fatalf("result %+v\n%s", res, out)
	}
	calls := strings.Join(a.calls, "\n")
	for _, want := range []string{
		"reset pg=1 redis=redis:6379 kafka=true",
		`stubs payments [POST /payments 402 {"status":"DECLINED"}]`,
		"stubs payments []", // removed for the second scenario
		"sql postgres://envyard:envyard@postgres:5432/orders SELECT status FROM orders",
	} {
		if !strings.Contains(calls, want) {
			t.Errorf("missing call %q in:\n%s", want, calls)
		}
	}
	if strings.Index(calls, "stubs payments [POST") > strings.Index(calls, "http POST gateway/checkout") {
		t.Errorf("stubs must be installed before the trigger:\n%s", calls)
	}
}

func TestNegativeCheckFails(t *testing.T) {
	a := happyAgent() // payment-processed IS published
	_, out := run(t, a, phase2)
	if !strings.Contains(out, "[payments] published to (payment-processed), but the scenario says it must not") {
		t.Fatalf("output:\n%s", out)
	}
	if !strings.Contains(out, "no row matches") {
		t.Fatalf("SQL failure missing:\n%s", out)
	}
}

func TestMockOfUndeployedService(t *testing.T) {
	a := happyAgent()
	src := strings.Replace(phase2, "Mock [payments]", "Mock [notifications]", 1)
	src = strings.Replace(src, "POST /payments responds 402 with { \"status\": \"DECLINED\" }", "POST /x responds 200", 1)
	_, out := run(t, a, src)
	if !strings.Contains(out, "Mock [notifications]: the service is not deployed") {
		t.Fatalf("output:\n%s", out)
	}
}

func TestWrongResponseFailsWithoutWaiting(t *testing.T) {
	a := happyAgent()
	src := strings.Replace(flow, "responds 200", "responds 409", 1)
	start := time.Now()
	_, out := run(t, a, src)
	if !strings.Contains(out, "responded 200, expected 409") {
		t.Fatalf("output:\n%s", out)
	}
	if strings.Contains(out, "waited") || time.Since(start) > 250*time.Millisecond {
		t.Fatalf("a wrong response is final; it must not wait for the timeout (%s):\n%s", time.Since(start), out)
	}
}

func TestProgressReportsEveryLine(t *testing.T) {
	var got []Progress
	runWith(t, happyAgent(), flow, func(r *Runner) { r.Progress = func(p Progress) { got = append(got, p) } })
	var last Progress
	lines := map[int]Status{}
	for _, p := range got {
		if p.Role == "scenario" {
			last = p
		} else {
			lines[p.Line] = p.Status
		}
	}
	if got[0].Role != "scenario" || got[0].Status != Running {
		t.Errorf("first update = %+v", got[0])
	}
	if last.Status != Passed {
		t.Errorf("scenario ended %+v", last)
	}
	for line, st := range lines {
		if st != Passed {
			t.Errorf("line %d ended %s", line, st)
		}
	}
	if len(lines) == 0 {
		t.Error("no line updates")
	}
}

// A trigger that never answers is when the trace matters most: it shows where the flow stopped.
func TestFailedTriggerIsStillCheckedAndTraced(t *testing.T) {
	a := happyAgent()
	a.httpErr = errors.New("no response after 30s")
	a.messages = map[string][]agentapi.Message{} // payments never published
	src := strings.Replace(flow, "Before Flow:\n  [HTTP] PUT /inventory/SKU-1 inputs [inventory] with { \"available\": 10, \"unitPrice\": 19.90 }\n", "", 1)
	start := time.Now()
	res, out := run(t, a, src)
	if res.Failed != 1 {
		t.Fatalf("result %+v\n%s", res, out)
	}
	if time.Since(start) > 250*time.Millisecond {
		t.Errorf("the checks run once after a failed trigger, they must not wait for the timeout (%s)", time.Since(start))
	}
	c := res.Cases[0]
	if !strings.Contains(c.Failures[0], "When (line 5): no response after 30s") {
		t.Errorf("the trigger's error must come first: %v", c.Failures)
	}
	var ok []bool
	for _, s := range c.Steps {
		ok = append(ok, s.OK)
	}
	// When, gateway -> orders, orders -> payments, payments -> topic, gateway responds
	if want := []bool{false, true, true, false, false}; !slices.Equal(ok, want) {
		t.Errorf("steps = %v, want %v\n%s", ok, want, out)
	}
	if len(c.Events) != 2 {
		t.Errorf("events = %+v", c.Events)
	}
	if !strings.Contains(out, "[gateway] did not respond") || strings.Contains(out, "waited") {
		t.Errorf("output:\n%s", out)
	}
}

func TestTriggerWaitsAsLongAsTheChecks(t *testing.T) {
	for timeout, want := range map[time.Duration]time.Duration{10 * time.Second: 30 * time.Second, 45 * time.Second: 45 * time.Second} {
		a := happyAgent()
		r := &Runner{LW: mustLoad(t), Agent: a}
		if _, err := r.act(flowyard.Step{Kind: flowyard.HTTPRequest, Target: "gateway"}, timeout, nil); err != nil {
			t.Fatal(err)
		}
		if got := a.actions[0].Timeout(); got != want {
			t.Errorf("@timeout %s: the trigger waits %s, want %s", timeout, got, want)
		}
	}
}

func mustLoad(t *testing.T) *model.LoadedWorkspace {
	t.Helper()
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "acme", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return lw
}

func TestWaitConsumers(t *testing.T) {
	polls := 0
	answers := [][]string{{"a"}, nil, {"a"}, nil, nil} // ready once is not enough: it may be rebalancing
	left, err := WaitConsumers(t.Context(), func() ([]string, error) { polls++; return answers[polls-1], nil }, time.Minute, time.Millisecond)
	if err != nil || left != nil || polls != 5 {
		t.Errorf("left=%v err=%v polls=%d", left, err, polls)
	}
	left, err = WaitConsumers(t.Context(), func() ([]string, error) { return []string{"a"}, nil }, 5*time.Millisecond, time.Millisecond)
	if err != nil || len(left) != 1 {
		t.Errorf("left=%v err=%v", left, err)
	}
}

const follow = `@flow('checkout')

Scenario: same id
  Mock on (a) with { "id": "$x" } outputs to (b) with { "id": "$x" }
  When [HTTP] POST /checkout inputs [gateway] headers { "X-Tenant": "acme" } with { "sku": "SKU-1", "quantity": 2 }
  Then [gateway] [HTTP] responds 200 headers { "x-id": "$id" }
  Then [orders] [HTTP] POST /payments inputs [payments] headers { "X-Id": "$id" }
  Then [payments] [KAFKA_MESSAGE] outputs to (payment-processed) headers { "tenant": "acme" } with { "paymentId": "$id" }
  Then not [orders] [KAFKA_MESSAGE] outputs to (order-created) with { "id": "$id" }

Scenario: no mocks
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1", "quantity": 2 }
`

func followAgent() *fakeAgent {
	return &fakeAgent{
		onHTTP: func(agentapi.HTTPAction) agentapi.HTTPResult {
			return agentapi.HTTPResult{Status: 200, Headers: map[string]string{"X-Id": "42"}}
		},
		records: map[string][]agentapi.Record{"payments": {
			{Method: "POST", Path: "/payments", Caller: "orders", RequestHeaders: map[string]string{"X-Id": "41"}},
			{Method: "POST", Path: "/payments", Caller: "orders", RequestHeaders: map[string]string{"X-Id": "42"}}}},
		messages: map[string][]agentapi.Message{
			"payment-processed": {{Value: `{"paymentId":42}`, Headers: map[string]string{"tenant": "acme"}}},
			"order-created":     {{Value: `{"id":41}`}},
		},
	}
}

func TestVariablesHeadersAndKafkaMocks(t *testing.T) {
	a := followAgent()
	res, out := run(t, a, follow)
	if res.Passed != 2 {
		t.Fatalf("result %+v\n%s", res, out)
	}
	if a.actions[0].Headers["X-Tenant"] != "acme" {
		t.Errorf("action = %+v", a.actions[0])
	}
	if len(a.mocks) != 2 || len(a.mocks[0]) != 1 || len(a.mocks[1]) != 0 {
		t.Errorf("the mock lasts for its scenario: %+v", a.mocks)
	}
	if m := a.mocks[0][0]; m.Topic != "a" || m.ReplyTopic != "b" || string(m.Match) != `{"id":"$x"}` || string(m.Reply) != `{"id":"$x"}` {
		t.Errorf("mock = %+v", m)
	}

	a = followAgent()
	a.messages["payment-processed"][0].Value = `{"paymentId":43}`
	a.messages["order-created"][0].Value = `{"id":42}`
	_, out = run(t, a, follow)
	for _, want := range []string{`expected $id ("42"), got 43`, "[orders] published to (order-created), but the scenario says it must not"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestLinesWaitForTheirVariable(t *testing.T) {
	a := followAgent()
	a.records = nil
	src := strings.Replace(follow, `responds 200 headers { "x-id": "$id" }`, "responds 200", 1)
	_, out := run(t, a, src)
	if !strings.Contains(out, "not checked: it needs $id, which line 7 did not capture") {
		t.Errorf("output:\n%s", out)
	}
}

func TestMockedMessagesAreNotTheService(t *testing.T) {
	a := happyAgent()
	a.messages["payment-processed"][0].Mocked = true
	res, out := run(t, a, flow)
	if res.Failed != 1 || !strings.Contains(out, "nothing was published after the trigger") {
		t.Fatalf("result %+v\n%s", res, out)
	}
	for _, e := range res.Cases[0].Events {
		if e.Kind == "kafka" && (e.From != Envyard || !e.Stubbed || e.Verdict != Unverified) {
			t.Errorf("event = %+v", e)
		}
	}
}

func TestMongoInstructions(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "reviews", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	a := &fakeAgent{
		onHTTP: func(agentapi.HTTPAction) agentapi.HTTPResult {
			return agentapi.HTTPResult{Status: 201, Body: `{"id":"65f0"}`}
		},
		documents: map[string][]json.RawMessage{
			"reviews": {json.RawMessage(`{"_id":"65f0","stars":5}`)},
		},
	}
	res, out := runWith(t, a, `@flow('reviews')

Before Scenario:
  [MONGO] executes {
    "insert": "z", "documents": [ { "b": 1, "a": "$x" } ]
  } on [reviews]

Scenario: ok
  When [HTTP] POST /reviews inputs [reviews] with { "stars": 5 }
  Then [reviews] [HTTP] responds 201 with { "id": "$id" }
  Then [reviews] [MONGO] query (reviews) { "_id": { "$oid": "$id" } } with [ { "_id": "$id", "stars": 5 } ]

Scenario: bad
  When [HTTP] POST /reviews inputs [reviews] with { "stars": 5 }
  Then [reviews] [MONGO] query (reviews) with [ { "stars": 4 } ]
  Then [reviews] [MONGO] query (nothing)
`, func(r *Runner) { r.LW = lw })
	if res.Passed != 1 || res.Failed != 1 {
		t.Fatalf("result %+v\n%s", res, out)
	}
	calls := strings.Join(a.calls, "|")
	const url = "mongodb://mongodb:27017/reviews?replicaSet=rs0"
	for _, want := range []string{
		"mongo " + url + " () {\n    \"insert\": \"z\", \"documents\": [ { \"b\": 1, \"a\": \"$x\" } ]\n  }", // as written: the order matters
		"mongo " + url + ` (reviews) { "_id": { "$oid": "65f0" } }`,
	} {
		if !strings.Contains(calls, want) {
			t.Errorf("missing %q in %s", want, calls)
		}
	}
	got := strings.Join(res.Cases[1].Failures, "\n")
	for _, want := range []string{"documents differ: $[0].stars: expected 4, got 5", "the query returned no documents"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in %s", want, got)
		}
	}
}

// The content of an object may be a file next to the scenarios, also a binary one.
func TestS3ObjectFromAFile(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "reviews", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "note.pdf"), []byte{'%', 0xff, 0}, 0o644); err != nil {
		t.Fatal(err)
	}
	f, diags := flowyard.Parse(filepath.Join(dir, "a.flowyard"), `@flow('reviews')

Scenario: s
  When [S3] inputs to (review-files/in/1.pdf) headers { "x-amz-meta-a": "b" } from "note.pdf"
  Then not [reviews] [S3] outputs to (review-files/none)
`)
	if diags = append(diags, flowyard.Check(lw, f)...); len(diags) > 0 {
		t.Fatal(diags)
	}
	a := &fakeAgent{}
	r := &Runner{LW: lw, Agent: a, Out: io.Discard}
	if _, err := r.act(*f.Scenarios[0].Stages[0].When, 0, nil); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(a.calls, "|"); got != "put review-files/in/1.pdf application/pdf map[x-amz-meta-a:b] from note.pdf" {
		t.Errorf("calls = %s", got)
	}
}

func TestS3Instructions(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "reviews", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	a := &fakeAgent{
		objects: map[string][]agentapi.Object{"review-files": {
			{Key: "in/1", Body: `[1]`, Mine: true},
			{Key: "out/1.json", Body: `{"id":"a","n":2}`, Headers: map[string]string{"Content-Type": "application/json"}},
			{Key: "out/2.csv", Body: "a,b\n", Headers: map[string]string{"Content-Type": "text/csv"}},
			{Key: "out/big", Error: "it has 9 bytes"},
		}},
	}
	res, out := runWith(t, a, `@flow('reviews')

Scenario: ok
  When [S3] inputs to (review-files/in/1) headers { "x-amz-meta-a": "b" } with [1]
  Then [reviews] [S3] outputs to (review-files/out/*) headers { "content-type": "application/json" } with { "id": "$id" }
  Then [reviews] [S3] outputs to (review-files/*.csv) with "a,b\n"
  Then [reviews] [S3] outputs to (review-files/out/big)
  Then not [reviews] [S3] outputs to (review-files/in/*)

Scenario: bad
  When [S3] inputs to (review-files/in/1) with "text"
  Then [reviews] [S3] outputs to (review-files/out/1.json) with { "n": 3 }
  Then [reviews] [S3] outputs to (review-files/out/big) with "x"
  Then [reviews] [S3] outputs to (review-files/in/1)
  Then not [reviews] [S3] outputs to (review-files/out/*.csv)
`, func(r *Runner) { r.LW, r.Recorded = lw, []string{"reviews"} })
	if res.Passed != 1 || res.Failed != 1 {
		t.Fatalf("result %+v\n%s", res, out)
	}
	calls := strings.Join(a.calls, "|")
	for _, want := range []string{"mark buckets review-files|put review-files/in/1 application/json map[x-amz-meta-a:b] [1]",
		"put review-files/in/1 text/plain; charset=utf-8 map[] text"} {
		if !strings.Contains(calls, want) {
			t.Errorf("missing %q in %s", want, calls)
		}
	}
	got := strings.Join(res.Cases[1].Failures, "\n")
	for _, want := range []string{"out/1.json differs: $.n: expected 3, got 2", "out/big cannot be compared: it has 9 bytes",
		"(review-files/in/1); nothing was written there", "[reviews] wrote (review-files/out/*.csv), but"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in %s", want, got)
		}
	}
	var verdicts []string
	for _, e := range res.Cases[0].Events {
		verdicts = append(verdicts, e.From+" "+e.Path+" "+string(e.Verdict))
	}
	if v := strings.Join(verdicts, "|"); v != "envyard in/1 trigger|reviews out/1.json verified|reviews out/2.csv verified|reviews out/big verified" {
		t.Errorf("events = %s", v)
	}
}

// queues is the workspace of examples/shipping.
func queues(t *testing.T) *model.LoadedWorkspace {
	t.Helper()
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "shipping", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return lw
}

func TestQueues(t *testing.T) {
	a := &fakeAgent{sent: map[string][]agentapi.Message{
		"rabbitmq": {{Topic: "orders/order.created", Value: `{"orderId":"o-1","items":3}`, From: "orders"}, {Topic: "reply", Value: `{}`, From: "shipping"}},
		"sqs": {{Topic: "labels", Value: `{"orderId":"o-1","parcels":1}`, From: agentapi.AgentName}, {Topic: "labels", Value: `{"orderId":"o-1","parcels":2}`, From: "shipping"},
			{Topic: "labels", Value: `{"orderId":"o-2","parcels":2}`}},
	}}
	res, out := runWith(t, a, `@flow('x')
@timeout('1s')

Scenario: ok
  When [SQS] inputs to (labels) headers { "a": "b" } with { "orderId": "o-1", "parcels": 1 }
  Then [orders] [RABBITMQ] outputs to (orders/*) with { "orderId": "$id" }
  Then [shipping] [SQS] outputs to (labels) with { "orderId": "$id", "parcels": 2 }
  Then [shipping] [SQS] outputs to (labels) with { "orderId": "o-2" }
  Then not [shipping] [SQS] outputs to (labels) with { "parcels": 1 }

Scenario: bad
  When [RABBITMQ] inputs to (orders/order.created) with { "orderId": "o-1", "items": 3 }
  Then [orders] [SQS] outputs to (labels) with { "orderId": "o-1", "parcels": 2 }
`, func(r *Runner) {
		r.LW, r.Recorded, r.Workers, r.Brokers = queues(t), []string{"orders"}, []string{"shipping"}, []string{"rabbitmq", "sqs"}
	})
	if res.Passed != 1 || res.Failed != 1 || !strings.Contains(out, "a message came from [shipping], not [orders]") {
		t.Fatalf("result %+v\n%s", res, out)
	}
	calls := strings.Join(a.calls, "|")
	for _, want := range []string{`mark rabbitmq|mark sqs|send sqs labels map[a:b] {"orderId":"o-1","parcels":1}`, "send rabbitmq orders/order.created map[] "} {
		if !strings.Contains(calls, want) {
			t.Errorf("missing %q in %s", want, calls)
		}
	}
	var verdicts []string
	for _, e := range res.Cases[0].Events {
		verdicts = append(verdicts, e.Kind+" "+e.From+" "+e.To+" "+string(e.Verdict))
	}
	if v := strings.Join(verdicts, "|"); v != "rabbitmq orders (orders/order.created) verified|rabbitmq shipping (reply) unverified|"+
		"sqs envyard (labels) trigger|sqs shipping (labels) verified|sqs ? (labels) verified" {
		t.Errorf("events = %s", v)
	}
}

// The message shown is the one that is nearly right, not the first one.
func TestClosestMessage(t *testing.T) {
	a := happyAgent()
	a.messages["payment-processed"] = []agentapi.Message{
		{Value: `{"kind":"other","lines":[1,2,3]}`},
		{Value: `{"order":{"id":7,"amount":250},"lines":[1]}`},
	}
	_, out := run(t, a, `@flow('checkout')

Scenario: a
  When [HTTP] GET /orders inputs [gateway]
  Then [payments] [KAFKA_MESSAGE] outputs to (payment-processed) with { "order": { "id": 7, "amount": 251 }, "lines": [1] }
`)
	if !strings.Contains(out, "$.order.amount: expected 251, got 250") || strings.Contains(out, "missing field") {
		t.Error(out)
	}
}
