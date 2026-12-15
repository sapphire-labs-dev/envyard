package flowyard_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

var acmeDir = filepath.Join("..", "..", "examples", "acme")

func loadAcme(t *testing.T) *model.LoadedWorkspace {
	t.Helper()
	lw, err := load.Workspace(filepath.Join(acmeDir, "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return lw
}

func flowOf(f *flowyard.File) *flowyard.Flow { return &flowyard.Flow{Files: []*flowyard.File{f}} }

func TestParseExample(t *testing.T) {
	f, diags := flowyard.ParseFile(filepath.Join(acmeDir, "flows", "checkout.flowyard"))
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	if f.Flow != "checkout" || f.Timeout != 15*time.Second {
		t.Fatalf("flow=%q timeout=%v", f.Flow, f.Timeout)
	}
	if len(f.BeforeFlow) != 1 || len(f.BeforeScenario) != 1 || len(f.Scenarios) != 2 {
		t.Fatalf("hooks=%d/%d scenarios=%d", len(f.BeforeFlow), len(f.BeforeScenario), len(f.Scenarios))
	}
	s := f.Scenarios[0].Stages[0]
	if s.When.Kind != flowyard.HTTPRequest || s.When.Target != "gateway" || s.When.Method != "POST" {
		t.Fatalf("when = %+v", s.When)
	}
	if len(s.Thens) != 5 {
		t.Fatalf("thens = %d", len(s.Thens))
	}
	// multi-line JSON, numbers kept exact
	pay := s.Thens[2]
	if pay.Service != "orders" || pay.Target != "payments" {
		t.Fatalf("payments step = %+v", pay)
	}
	if amt := pay.Body.(map[string]any)["amount"]; amt != json.Number("39.80") {
		t.Fatalf("amount = %#v", amt)
	}
	kafka := s.Thens[3]
	if kafka.Kind != flowyard.MessageOutput || kafka.Topic != "payment-processed" || kafka.Service != "payments" {
		t.Fatalf("kafka step = %+v", kafka)
	}
	if want := []string{"inventory", "gateway", "orders", "payments"}; !reflect.DeepEqual(flowOf(f).Participants(), want) {
		t.Fatalf("participants = %v", flowOf(f).Participants())
	}
	if !reflect.DeepEqual(flowOf(f).Topics(model.Kafka), []string{"payment-processed"}) {
		t.Fatalf("topics = %v", flowOf(f).Topics(model.Kafka))
	}
}

func TestExampleChecksClean(t *testing.T) {
	f, diags := flowyard.ParseFile(filepath.Join(acmeDir, "flows", "checkout.flowyard"))
	diags = append(diags, flowyard.Check(loadAcme(t), f)...)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
}

func TestScenarioTags(t *testing.T) {
	f, diags := flowyard.Parse("t.flowyard", `@flow('x')

@timeout('3s')
Scenario: fast
  When [HTTP] GET /inventory/SKU-1 inputs [inventory]

Scenario: default
  When [HTTP] GET /inventory/SKU-1 inputs [inventory]
`)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	if f.Scenarios[0].Timeout != 3*time.Second || f.Scenarios[1].Timeout != flowyard.DefaultTimeout {
		t.Fatalf("timeouts = %v, %v", f.Scenarios[0].Timeout, f.Scenarios[1].Timeout)
	}
}

// expectations: line -> substring of the message
type want map[int]string

func assertDiags(t *testing.T, diags []flowyard.Diagnostic, w want, warnings bool) {
	t.Helper()
	got := map[int][]string{}
	for _, d := range diags {
		if d.Warning == warnings {
			got[d.Line] = append(got[d.Line], d.Msg)
		}
	}
	for line, sub := range w {
		found := false
		for _, m := range got[line] {
			if strings.Contains(m, sub) {
				found = true
			}
		}
		if !found {
			t.Errorf("line %d: want message containing %q, got %q", line, sub, got[line])
		}
	}
	for line, msgs := range got {
		if _, ok := w[line]; !ok {
			t.Errorf("line %d: unexpected %v", line, msgs)
		}
	}
}

func TestParseErrors(t *testing.T) {
	_, diags := flowyard.Parse("bad.flowyard", `# no @flow here
Scenario: a
  Then [gateway] [HTTP] responds 200
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1" }
  When [HTTP] POST /checkout inputs [gateway]
  Then [HTTP] POST /orders inputs [orders]
  Then [orders] [HTTP] FETCH /x inputs [inventory]
  Then [orders] [KAFKA_MESSAGE] inputs to (t) with {}
  When something else
  Then [gateway] [HTTP] responds 200 with { "broken": }

Scenario: a
  When [gateway] [HTTP] responds 200

@timeout('soon')
Scenario: b
  When [HTTP] GET /inventory/SKU-1 inputs [inventory]
`)
	assertDiags(t, diags, want{
		1:  "missing @flow",
		3:  "needs a When above it",
		5:  "the When above has no Then",
		6:  "needs the caller",
		7:  "unknown HTTP method",
		8:  "uses 'outputs'",
		9:  "cannot understand instruction",
		10: "invalid JSON",
		12: "duplicate scenario name",
		13: "'responds' is a check",
		15: "@timeout('soon')",
	}, false)
}

func TestTwoWhens(t *testing.T) {
	_, diags := flowyard.Parse("t.flowyard", `@flow('x')

Scenario: a
  When [HTTP] GET /inventory/SKU-1 inputs [inventory]
  When [HTTP] GET /inventory/SKU-2 inputs [inventory]
`)
	assertDiags(t, diags, want{5: "the When above has no Then"}, false)
}

func TestCheckAgainstContracts(t *testing.T) {
	f, diags := flowyard.Parse("bad.flowyard", `@flow('checkout')

Before Flow:
  [HTTP] PUT /inventory/SKU-1 inputs [inventory] with { "available": 10 }
  [KAFKA_MESSAGE] inputs to (price-updated) with { "sku": "SKU-1" }
  [KAFKA_MESSAGE] inputs to (order-created) with { "id": 1, "sku": "S" }

Scenario: wrong things
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1", "quantty": 2 }
  Then [gateway] [HTTP] POST /order inputs [orders] with { "sku": "SKU-1" }
  Then [gateway] [HTTP] POST /payments inputs [payments] with { "amount": 1 }
  Then [orders] [HTTP] POST /payments inputs [payments] with { "amount": "a lot" }
  Then [orders] [HTTP] GET /inventory/SKU-1 inputs [inventory] with { "x": 1 }
  Then [orders] [HTTP] POST /billing inputs [billing]
  Then [orders] [KAFKA_MESSAGE] outputs to (payment-processed) with { "status": "APPROVED" }
  Then [payments] [KAFKA_MESSAGE] outputs to (payment-processed) with { "status": "OK", "paymentId": "*" }
  Then [orders] [HTTP] responds 200
  Then [gateway] [HTTP] responds 418
  Then [gateway] [HTTP] responds 200 with { "order": { "status": "SHIPPED" } }

Scenario: fine with wildcards
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1", "quantity": 2 }
  Then [orders] [HTTP] POST /payments inputs [payments] with { "orderRef": "*", "amount": 39.8 }
  Then [gateway] [HTTP] responds 200 with { "order": { "id": "*", "amount": 39.80 } }
`)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	diags = flowyard.Check(loadAcme(t), f)
	assertDiags(t, diags, want{
		4:  "missing required field 'unitPrice'",
		6:  "missing required field 'status'",
		9:  "unknown field 'quantty'",
		10: "no path matches /order",
		11: "[gateway] does not declare [payments]",
		12: "expected number, got string",
		13: "declares no request body",
		14: "not in the workspace catalog",
		15: "[orders] does not declare topic (payment-processed)",
		16: `"OK" is not one of`,
		17: "refers to the trigger's target [gateway]",
		18: "does not declare status 418",
		19: `"SHIPPED" is not one of`,
	}, false)
	assertDiags(t, diags, want{5: "no service declares topic (price-updated)"}, true)
}

func TestDiscoverSkipsTestdataAndFindsExample(t *testing.T) {
	files, err := flowyard.Discover([]string{acmeDir})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 || !strings.HasSuffix(files[0], "checkout.flowyard") || !strings.HasSuffix(files[1], "orders.flowyard") {
		t.Fatalf("files = %v", files)
	}
}

func TestWorkerHasNoHTTP(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "request-reply", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	f, diags := flowyard.Parse("t.flowyard", `@flow('x')

Scenario: calls a worker
  When [HTTP] POST /x inputs [stock]
`)
	diags = append(diags, flowyard.Check(lw, f)...)
	if len(diags) != 1 || diags[0].Warning || !strings.Contains(diags[0].Msg, "[stock] is a worker") {
		t.Fatalf("diags = %v", diags)
	}
}

func TestHeadersVariablesAndKafkaMocks(t *testing.T) {
	f, diags := flowyard.Parse("t.flowyard", `@flow('x')

Scenario: s
  Mock on (in) headers { "corr": "$c" } with {
    "id": "$id", "text": "a } with { outputs to (b)"
  } outputs to (out)
    headers { "corr": "$c" }
    with { "id": "$id" }
  When [HTTP] POST /x inputs [a] headers { "Authorization": "Bearer {t} with x" } with { "n": 1 }
  Then [a] [HTTP] GET /y inputs [b] headers { "X-Id": "$id" }
  Then [a] [SQL] query "SELECT headers FROM t WHERE x = 'a with b'" with [
    { "id": "$id" }
  ]
  Then not [a] [KAFKA_MESSAGE] outputs to (t) with { "id": "$id" }
`)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	s := f.Scenarios[0].Stages[0]
	m := s.Setup[0]
	if m.Kind != flowyard.KafkaMock || m.Topic != "in" || m.Headers["corr"] != "$c" || !m.HasBody ||
		m.Reply.Topic != "out" || m.Reply.Headers["corr"] != "$c" || !reflect.DeepEqual(m.Reply.Body, map[string]any{"id": "$id"}) {
		t.Errorf("mock = %+v reply = %+v", m, m.Reply)
	}
	if s.When.Headers["Authorization"] != "Bearer {t} with x" || !s.When.HasBody {
		t.Errorf("when = %+v", s.When)
	}
	if s.Thens[0].Headers["X-Id"] != "$id" || s.Thens[0].HasBody {
		t.Errorf("then = %+v", s.Thens[0])
	}
	if !strings.Contains(s.Thens[1].SQL, "a with b") || !s.Thens[1].HasBody || len(s.Thens) != 3 {
		t.Errorf("sql = %+v", s.Thens[1])
	}
	if got := flowOf(f).Topics(model.Kafka); !reflect.DeepEqual(got, []string{"in", "out", "t"}) {
		t.Errorf("topics = %v", got)
	}
}

func TestVariableAndMockErrors(t *testing.T) {
	for line, want := range map[string]string{
		`When [HTTP] POST /x inputs [a] with { "id": "$id" }`:                               "$id has no value here",
		`When [HTTP] POST /x inputs [a] headers { "n": 1 }`:                                 "header 'n' must be a string",
		`Then not [a] [KAFKA_MESSAGE] outputs to (t) with { "id": "$id" }`:                  "$id is not captured by a Then above",
		`Mock on (x) with { "a": 1 } outputs to (z) with { "id": "$id" }`:                   "$id is not captured by the 'on' part",
		`Mock on (x) outputs to (z)`:                                                        "needs 'with {...}'",
		`Mock on (x) with { "a": 1 }`:                                                       "a Kafka mock is:",
		`Mock on (x) outputs to (x) with {}`:                                                "cannot answer on the topic it listens to",
		`Mock [a] [HTTP] GET /x responds 200 with { "id": "$id" }`:                          "$id has no value here",
		`Then [a] [SQL] query "SELECT 1" headers { "a": "b" }`:                              "no headers",
		`Then [a] [KAFKA_MESSAGE] outputs to (t) headers { "a": "b" } { "forgot": "with" }`: "expected 'with'",
	} {
		given := ""
		if strings.HasPrefix(line, "Then") {
			given = "When [HTTP] GET /x inputs [a]\n  "
		}
		_, diags := flowyard.Parse("t.flowyard", "@flow('x')\n\nScenario: s\n  "+given+line+"\n")
		var msgs []string
		for _, d := range diags {
			msgs = append(msgs, d.Msg)
		}
		if !strings.Contains(strings.Join(msgs, "\n"), want) {
			t.Errorf("%s\n  got  %v\n  want %q", line, msgs, want)
		}
	}
}

func TestKafkaMockIsCheckedAgainstContracts(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "request-reply", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	f, _ := flowyard.Parse("t.flowyard", `@flow('x')

Scenario: s
  Mock on (order-requested) with { "quantity": "$q", "typo": 1 } outputs to (order-result) with { "quantity": "$q", "status": "MAYBE" }
  When [HTTP] POST /orders inputs [orders-api] with { "sku": "A", "quantity": 1 }
`)
	var msgs []string
	for _, d := range flowyard.Check(lw, f) {
		msgs = append(msgs, d.Msg)
	}
	all := strings.Join(msgs, "\n")
	for _, want := range []string{"unknown field 'typo'", "missing required field 'correlationId'", `"MAYBE" is not one of`} {
		if !strings.Contains(all, want) {
			t.Errorf("missing %q in:\n%s", want, all)
		}
	}
	if strings.Contains(all, "quantity: expected integer") {
		t.Errorf("a variable fits any type:\n%s", all)
	}
}

func TestAvroMessagesAreChecked(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "ledger", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	f, diags := flowyard.Parse("t.flowyard", `@flow('x')

Scenario: s
  When [KAFKA_MESSAGE] inputs to (payment-approved) with { "amount": "39.80", "approvedAt": "2026-12-12T10:00:00Z", "note": 5 }
  Then [ledger] [KAFKA_MESSAGE] outputs to (entry-recorded) with { "kind": "OTHER", "note": null, "entryId": "$e", "typo": 1 }
  Then [ledger] [SQL] query "SELECT 1"
`)
	diags = append(diags, flowyard.Check(lw, f)...)
	var all strings.Builder
	for _, d := range diags {
		all.WriteString(d.String() + "\n")
	}
	for _, want := range []string{"t.flowyard:4: error: message does not match the Avro schema of [payments]", "missing required field 'paymentId'",
		"$.amount: expected number", "$.note: expected string", `"OTHER" is not one of`, "unknown field 'typo'"} {
		if !strings.Contains(all.String(), want) {
			t.Errorf("missing %q in:\n%s", want, all.String())
		}
	}
	if strings.Contains(all.String(), "missing required field 'note'") || strings.Contains(all.String(), "[SQL]") || len(diags) != 5 {
		t.Errorf("diagnostics:\n%s", all.String())
	}
}

func TestProtobufMessagesAreChecked(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "ledger", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	check := func() (int, string) {
		f, diags := flowyard.Parse("t.flowyard", `@flow('x')

Scenario: s
  When [KAFKA_MESSAGE] inputs to (receipt-requested) with { "payment_id": "p", "channel": "FAX", "email": null, "lines": [ { "quantity": "2" } ] }
  Then [receipts] [KAFKA_MESSAGE] outputs to (receipt-issued) with { "totalCents": 5, "lines": [] }
`)
		diags = append(diags, flowyard.Check(lw, f)...)
		var all strings.Builder
		for _, d := range diags {
			all.WriteString(d.String() + "\n")
		}
		return len(diags), all.String()
	}
	n, all := check()
	for _, want := range []string{"does not match the Protobuf schema of [payments]", "unknown field 'payment_id' (contract has: channel, email, lines, paidAt, paymentId)",
		`"FAX" is not one of`, "$.lines[0].quantity: expected integer", "schema of [receipts] (receipt-issued): $: unknown field 'lines'"} {
		if !strings.Contains(all, want) {
			t.Errorf("missing %q in:\n%s", want, all)
		}
	}
	if n != 4 {
		t.Errorf("diagnostics:\n%s", all)
	}
	lw.MustService("receipts").Manifest.Provides.Events[0].Message = "Nope"
	if _, all := check(); !strings.Contains(all, "it has no message 'Nope'") {
		t.Errorf("diagnostics:\n%s", all)
	}
}

func TestMongoInstructionsAreChecked(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "reviews", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	const start = "@flow('x')\n\nScenario: s\n  When [HTTP] GET /products/a/rating inputs [reviews]\n  Then [reviews] [HTTP] responds 200\n  "
	for line, want := range map[string]string{
		`Then [reviews] [MONGO] query (c)`:                                             "",
		`Then [reviews] [MONGO] query (c) { "with": { "$gt": 1 } } with { "a": "$a" }`: "",
		"Then [reviews] [MONGO] query (c) {\n \"a\": 1\n }\n with [\n {} ]":            "",
		`Then [reviews] [MONGO] query (c) { "_id": "$id" }`:                            "$id is not captured by a Then above: a filter only uses variables",
		`Then [reviews] [MONGO] query (c) { "_id": { "$oid": "x" } }`:                  "invalid MongoDB document",
		`Then [reviews] [MONGO] query (c) { a: 1 }`:                                    "invalid JSON in the filter",
		`Then [reviews] [MONGO] query (c) with 5`:                                      "is a list of documents",
		`Then [MONGO] executes { "ping": 1 } on [reviews]`:                             "'executes' is an action",
		`Then not [reviews] [MONGO] query (c)`:                                         "'Then not' works with HTTP calls, Kafka outputs, S3 outputs and Redis keys only",
		`Then [reviews] [SQL] query "SELECT 1"`:                                        "no database for [SQL]: it does not declare mysql or postgres",
		`Then [reviews] [MONGO] query (c) headers { "a": "b" }`:                        "database instructions have no headers",
	} {
		f, diags := flowyard.Parse("t.flowyard", start+line+"\n")
		diags = append(diags, flowyard.Check(lw, f)...)
		var all strings.Builder
		for _, d := range diags {
			all.WriteString(d.String() + "\n")
		}
		if (want == "" && len(diags) > 0) || !strings.Contains(all.String(), want) {
			t.Errorf("%s\n  got: %s  want: %s", line, all.String(), want)
		}
	}
}

func TestCrateInstructionsAreChecked(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "sensors", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	const start = "@flow('x')\n\nScenario: s\n  When [CRATE] executes \"DELETE FROM readings\" on [readings]\n  "
	for line, want := range map[string]string{
		`Then [readings] [CRATE] query "SELECT 1"`:                      "",
		`Then [readings] [SQL] query "SELECT 1" with { "a": 1 }`:        "",
		`Then [devices] [CRATE] query "SELECT 1"`:                       "no database for [CRATE]: it does not declare cratedb",
		`Then [CRATE] executes "SELECT 1" on [readings]`:                `use: Then [svc] [CRATE] query`,
		`Then [readings] [CRATE] query "SELECT 1" headers { "a": "b" }`: "database instructions have no headers",
		`Then not [readings] [CRATE] query "SELECT 1"`:                  "'Then not' works with",
	} {
		f, diags := flowyard.Parse("t.flowyard", start+line+"\n")
		diags = append(diags, flowyard.Check(lw, f)...)
		var all strings.Builder
		for _, d := range diags {
			all.WriteString(d.String() + "\n")
		}
		if (want == "" && len(diags) > 0) || !strings.Contains(all.String(), want) {
			t.Errorf("%s\n  got: %s  want: %s", line, all.String(), want)
		}
	}
}

func TestS3InstructionsAreChecked(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "reviews", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	const get = "When [HTTP] GET /products/a/rating inputs [reviews]\n  "
	for src, want := range map[string]string{
		get + `Then [reviews] [S3] outputs to (review-files/a/*.csv)`:                                    "",
		get + "Then [reviews] [S3] outputs to (review-files/a/b)\n headers {\"x\": \"*\"}\n with \"$c\"": "",
		get + `Then not [reviews] [S3] outputs to (review-files/a b/*)`:                                  "",
		`When [S3] inputs to (review-files/a) with "text"`:                                               "",
		`When [S3] inputs to (review-files/a) headers { "X-Amz-Meta-A": "1" } with [1]`:                  "",
		`When [S3] inputs to (review-files/a) headers { "Trace": "1" } with [1]`:                         "header 'Trace' is not one an object keeps",
		`When [S3] inputs to (other-files/a) with [1]`:                                                   "no service declares bucket 'other-files'",
		`When [S3] inputs to (review-files/*) with [1]`:                                                  "cannot have *",
		`When [S3] inputs to (review-files/a)`:                                                           "needs its content",
		`When [S3] inputs to (review-files/a) from "testdata/nothing.pdf"`:                               "file not found",
		`When [S3] inputs to (review-files/a) headers { "Content-Type": "x/y" } from "flowyard_test.go"`: "",
		`When [S3] inputs to (review-files/a) from "/etc/passwd"`:                                        "relative to the folder",
		`When [S3] inputs to (review-files/a) with [1] from "a"`:                                         "not both",
		`When [S3] inputs to (review-files/a) from "a" with [1]`:                                         "cannot understand",
		get + `Then [reviews] [S3] outputs to (review-files/a) from "a.pdf"`:                             "'from' is for writing",
		`When [S3] inputs to (review-files) with [1]`:                                                    "cannot understand",
		get + `Then [reviews] [S3] outputs to (other-files/a)`:                                           "[reviews] does not declare bucket 'other-files'",
		get + `Then [S3] outputs to (review-files/a)`:                                                    "needs the service",
	} {
		f, diags := flowyard.Parse("t.flowyard", "@flow('x')\n\nScenario: s\n  "+src+"\n")
		diags = append(diags, flowyard.Check(lw, f)...)
		var all strings.Builder
		for _, d := range diags {
			all.WriteString(d.String() + "\n")
		}
		if (want == "" && len(diags) > 0) || !strings.Contains(all.String(), want) {
			t.Errorf("%s\n  got: %s  want: %s", src, all.String(), want)
		}
	}
}

// Running one flow must not need the contracts of the others.
func TestOnlyTheChosenFlowIsChecked(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "acme", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, flow := range []string{"one", "two"} {
		src := "@flow('" + flow + "')\n\nScenario: s\n  When [HTTP] GET /nothing inputs [" + flow + "]\n  Then [" + flow + "] [HTTP] responds 200\n"
		if err := os.WriteFile(filepath.Join(dir, flow+".flowyard"), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cat, err := flowyard.Load(lw, []string{dir}, nil, "one")
	if err != nil {
		t.Fatal(err)
	}
	if len(cat.Flows) != 2 || len(cat.Errors("one")) == 0 || len(cat.Errors("two")) != 0 {
		t.Errorf("flows %v, diagnostics %v", cat.Names(), cat.Diagnostics)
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

func TestQueueInstructions(t *testing.T) {
	lw := queues(t)
	const order, when = `{ "orderId": "o-1", "items": 3 }`, "When [SQS] inputs to (labels) with { \"orderId\": \"o\", \"parcels\": 1 }\n  "
	for src, want := range map[string]string{
		`When [RABBITMQ] inputs to (orders/order.created) headers { "tenant": "a" } with ` + order: "",
		`When [RABBITMQ] inputs to (orders/order.created) with { "orderId": 1, "items": 3 }`:       "does not match the AsyncAPI of [orders]",
		`When [RABBITMQ] inputs to (shipping-orders) with {}`:                                      "no service declares rabbitmq (shipping-orders)",
		`When [RABBITMQ] inputs to (orders/*) with {}`:                                             "only a [RABBITMQ] check can have *",
		`When [RABBITMQ] inputs to (orders/order.created)`:                                         "needs 'with",
		`When [SQS] inputs to (labels) with { "orderId": "o" }`:                                    "does not match the AsyncAPI of [shipping]",
		when + `Then [orders] [RABBITMQ] outputs to (orders/*) with { "items": 3 }`:                "",
		when + `Then [orders] [RABBITMQ] outputs to (orders/*) with { "items": "x" }`:              "does not match the AsyncAPI",
		when + `Then [orders] [RABBITMQ] outputs to (other/order.created)`:                         "[orders] does not declare rabbitmq (other/order.created) in provides.events (declared: orders/order.created)",
		when + `Then [shipping] [SQS] outputs to (labels)`:                                         "",
		when + `Then [shipping] [SQS] outputs to (lab*)`:                                           "only a [RABBITMQ] check can have *",
		when + `Then [shipping] [SQS] inputs to (labels)`:                                          "Then [svc] [SQS] outputs to (labels)",
		when + `Then [SQS] outputs to (labels)`:                                                    "needs the publisher",
	} {
		f, diags := flowyard.Parse("t.flowyard", "@flow('x')\n\nScenario: s\n  "+src+"\n")
		diags = append(diags, flowyard.Check(lw, f)...)
		got := ""
		for _, d := range diags {
			got += d.String() + "\n"
		}
		if (want == "") != (got == "") || !strings.Contains(got, want) {
			t.Errorf("%s\n  got: %s\n  want: %s", src, got, want)
		}
	}
}

func TestFlowNames(t *testing.T) {
	for name, ok := range map[string]bool{"checkout": true, "Pedido nº 2": true, "emissão v1.2": true, "../../x": false, `a\b`: false, ".git": false} {
		_, diags := flowyard.Parse("t.flowyard", "@flow('"+name+"')\n\nScenario: a\n  When [HTTP] GET /x inputs [a]\n  Then [a] [HTTP] responds 200\n")
		if bad := strings.Contains(fmt.Sprint(diags), "invalid flow name"); bad == ok {
			t.Errorf("%s: %v", name, diags)
		}
	}
}
