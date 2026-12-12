package flowyard_test

import (
	"encoding/json"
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
	s := f.Scenarios[0]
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
	if kafka.Kind != flowyard.KafkaOutput || kafka.Topic != "payment-processed" || kafka.Service != "payments" {
		t.Fatalf("kafka step = %+v", kafka)
	}
	if want := []string{"inventory", "gateway", "orders", "payments"}; !reflect.DeepEqual(f.Participants(), want) {
		t.Fatalf("participants = %v", f.Participants())
	}
	if !reflect.DeepEqual(f.Topics(), []string{"payment-processed"}) {
		t.Fatalf("topics = %v", f.Topics())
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
		2:  "scenario 'a' has no When", // it starts with a Then, so no When is ever accepted
		4:  "When must be the first line",
		5:  "When must be the first line",
		6:  "needs the caller",
		7:  "unknown HTTP method",
		8:  "uses 'outputs'",
		9:  "When must be the first line",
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
	assertDiags(t, diags, want{5: "already has a When"}, false)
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
