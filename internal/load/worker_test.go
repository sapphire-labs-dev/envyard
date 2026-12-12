package load_test

import (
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
		"stock: consumes: 'topic' is required", "billing: consumes needs kafka"} {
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
