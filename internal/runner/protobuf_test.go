package runner

import (
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// A scenario writes JSON, the service gets Protobuf, and what comes back is JSON again.
func TestProtobufOverHTTP(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "ledger", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	lw.Services["payments"].Manifest.Provides.HTTP = &model.HTTP{Protobuf: []model.ProtoEndpoint{
		{Operation: "POST /receipts/{id}", Proto: "proto/receipts.proto", Request: "ReceiptRequested", Response: "ReceiptRequested"}}}
	a := &fakeAgent{records: map[string][]agentapi.Record{}}
	a.onHTTP = func(act agentapi.HTTPAction) agentapi.HTTPResult {
		text := agentapi.BinaryPrefix + base64.StdEncoding.EncodeToString(act.Raw)
		a.records["payments"] = []agentapi.Record{{Method: "POST", Path: act.Path, Caller: "receipts", Status: 200, RequestBody: text, ResponseBody: text}}
		return agentapi.HTTPResult{Status: 200, Body: text}
	}
	r := &Runner{LW: lw, Agent: a, stubbed: map[string]bool{}, faulty: map[string]bool{}, Recorded: []string{"payments"}}
	f, diags := flowyard.Parse("t.flowyard", `@flow('x')

Scenario: s
  Mock [payments] [HTTP] POST /receipts/2 responds 200 with { "paymentId": "p-9" }
  Mock [payments] [HTTP] POST /receipts/3 responds 422 with { "error": "x" }
  When [HTTP] POST /receipts/1 inputs [payments] with { "paymentId": "p-1" }
  Then [payments] [HTTP] responds 200 with { "paymentId": "p-1" }
`)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	res, err := r.act(*f.Scenarios[0].Stages[0].When, time.Second, jsonmatch.Vars{})
	if err != nil {
		t.Fatal(err)
	}
	if act := a.actions[0]; act.Body != nil || !strings.Contains(string(act.Raw), "p-1") || act.Headers["Content-Type"] != protobufType {
		t.Errorf("sent %+v", act)
	}
	if !strings.Contains(res.Body, `"paymentId":"p-1"`) {
		t.Errorf("response = %s", res.Body)
	}
	recs, _ := r.records("payments")
	if !strings.Contains(recs[0].RequestBody, `"paymentId":"p-1"`) || !strings.Contains(recs[0].ResponseBody, `"paymentId":"p-1"`) {
		t.Errorf("records = %+v", recs)
	}

	var got []agentapi.Stub
	r.Agent = stubs{a, &got}
	if err := r.installStubs(f.Scenarios[0].Stages[0].Setup, jsonmatch.Vars{}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("stubs = %+v", got)
	}
	for _, s := range got {
		proto := s.Status == 200
		if (s.Raw != nil) != proto || proto != (s.Headers["Content-Type"] == protobufType) || proto && !strings.Contains(string(s.Raw), "p-9") {
			t.Errorf("stub = %+v", s)
		}
	}
}

type stubs struct {
	*fakeAgent
	got *[]agentapi.Stub
}

func (s stubs) Stubs(_ string, list []agentapi.Stub) error {
	*s.got = append(*s.got, list...)
	return nil
}

func TestWhoSentAMessage(t *testing.T) {
	lw := mustLoad(t)
	topic := lw.Services["payments"].Manifest.Provides.Events
	lw.Services["orders"].Manifest.Provides.Events = append(lw.Services["orders"].Manifest.Provides.Events, topic...)
	a := happyAgent()
	a.messages["payment-processed"] = []agentapi.Message{{Value: `{"n":1}`, Offset: 4, Key: "k"}, {Value: `{"n":2}`}, {Value: `{"n":3}`}}
	r := &Runner{LW: lw, Agent: a, Recorded: []string{"orders", "payments"}}
	stage := &flowyard.Stage{}
	for i, svc := range []string{"payments", "orders"} {
		stage.Thens = append(stage.Thens, flowyard.Step{Kind: flowyard.MessageOutput, Broker: model.Kafka, Topic: "payment-processed", Service: svc,
			HasBody: true, Body: map[string]any{"n": float64(i + 1)}, Min: 1, Max: -1})
	}
	var from []string
	for _, e := range r.trace(stage, watched{topics: []string{"payment-processed"}}, jsonmatch.Vars{}) {
		if e.Kind == "kafka" {
			from = append(from, e.From)
		}
	}
	if got := strings.Join(from, ", "); got != "payments, orders, orders or payments" {
		t.Errorf("from %s", got)
	}
}

func TestNotesSayWhereTheTimeWent(t *testing.T) {
	a := happyAgent()
	a.waited = agentapi.ResetResult{WaitedMS: 28000, Behind: []string{"app (3)"}}
	res, out := run(t, a, "@flow('checkout')\n\n@reset\nScenario: a\n  When [HTTP] GET /orders inputs [gateway]\n")
	if res.Passed != 1 || !strings.Contains(out, "the reset waited 28s until every message was read: app (3)") || !strings.Contains(out, "commit.interval.ms") {
		t.Error(out)
	}
}
