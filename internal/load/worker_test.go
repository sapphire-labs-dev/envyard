package load_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

func requestReply(t *testing.T) *model.LoadedWorkspace {
	t.Helper()
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "request-reply", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return lw
}

func TestWorkerHasNoPort(t *testing.T) {
	lw := requestReply(t)
	if r := load.Validate(lw); !r.OK() || len(r.Warnings) > 0 {
		t.Fatalf("errors=%v warnings=%v", r.Errors, r.Warnings)
	}
	if p := lw.MustService("stock").Manifest.Port; p != 0 {
		t.Errorf("a worker got the default port %d", p)
	}

	lw.MustService("stock").Manifest.Port = 8080
	lw.MustService("stock").Manifest.Consumes = []model.Consumption{{Topic: "order-result", Partitions: 2}, {}}
	delete(lw.MustService("billing").Manifest.Requires.Infra, "kafka")
	lw.MustService("orders-api").Manifest.Requires.Services["billing"] = model.ServiceRequirement{}
	got := strings.Join(load.Validate(lw).Errors, "\n")
	for _, want := range []string{"stock: a worker has no HTTP port", "orders-api: requires.services.billing: it is a worker",
		"stock: consumes[order-result].partitions is 2, but orders-api says 3",
		"stock: consumes: one of topic, rabbitmq and sqs is required", "billing: consumes[stock-reserved] needs kafka"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
}

func TestAvroAndDatabases(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "ledger", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if r := load.Validate(lw); !r.OK() || len(r.Warnings) > 0 {
		t.Fatalf("errors=%v warnings=%v", r.Errors, r.Warnings)
	}
	m := lw.MustService("ledger").Manifest
	m.Requires.Infra["postgres"] = model.InfraRequirement{}
	m.Provides.Events[0].AsyncAPI = "x.yaml"
	lw.MustService("payments").Manifest.Provides.Events[0].Avro = "nope.avsc"
	got := strings.Join(load.Validate(lw).Errors, "\n")
	for _, want := range []string{"one SQL database, not mysql and postgres", "only one of asyncapi, avro and proto", "avro file not found: nope.avsc"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
}

func TestQueuesAreChecked(t *testing.T) {
	lw := &model.LoadedWorkspace{Workspace: &model.Workspace{}, Services: map[string]*model.LoadedService{}}
	lw.Workspace.ApplyDefaults()
	m := &model.Service{Name: "a", Worker: true, Image: &model.Image{Repository: "r/a"}}
	m.ApplyDefaults()
	m.Provides.Events = []model.Event{{RabbitMQ: "ex/key", AsyncAPI: "none.yaml"}, {SQS: "q", Topic: "t"}, {SQS: "a b"}, {SQS: "q2", Avro: "x.avsc"},
		{RabbitMQ: "x/y", Channel: "c"}, {}}
	m.Consumes = []model.Consumption{{RabbitMQ: "q"}, {SQS: "q"}, {RabbitMQ: "q.*"}, {SQS: "q", Partitions: 2}, {SQS: "q3", From: "ex/key"}, {RabbitMQ: "q4", From: "ex"}}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "defs.json"), []byte(`{"queues": [{"name": "q", "vhost": "shop"}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	m.Requires.Infra = map[string]model.InfraRequirement{"rabbitmq": {Definitions: "defs.json"}, "kafka": {Definitions: "defs.json"}}
	lw.Services["a"] = &model.LoadedService{Name: "a", Dir: dir, Manifest: m}
	got := strings.Join(load.Validate(lw).Errors, "\n")
	for _, want := range []string{"provides.events[ex/key].asyncapi file not found", "provides.events[q]: only one of topic, rabbitmq and sqs",
		"invalid SQS queue name 'a b'", "provides.events[q2]: avro and proto are only for Kafka", "provides.events[x/y].channel is only for asyncapi",
		"provides.events: one of topic, rabbitmq and sqs is required", "consumes[q] needs sqs in requires.infra", "consumes[q.*]: it is the name of a queue",
		"consumes[q]: listed twice", "consumes[q3].from is only for RabbitMQ", "consumes[q4].from must be an exchange", "virtual host 'shop'", "definitions are only for rabbitmq"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Contains(got, "consumes[q] needs rabbitmq") {
		t.Error(got)
	}
}
