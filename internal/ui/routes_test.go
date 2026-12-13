package ui

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

func TestBindings(t *testing.T) {
	for _, c := range []struct {
		kind, binding, key string
		want               bool
	}{
		{"topic", "order.*", "order.created", true}, {"topic", "order.*", "order.eu.created", false}, {"topic", "order.*", "order", false},
		{"topic", "order.#", "order", true}, {"topic", "order.#", "order.eu.created", true}, {"topic", "order.#", "orders.x", false},
		{"topic", "#", "", true}, {"topic", "#.created", "created", true}, {"topic", "a.#.b", "a.b", true}, {"topic", "a.#.b", "a.x.y.b", true},
		{"topic", "*.created", "order.*", true}, {"topic", "*.created", "order.*.paid", false}, {"topic", "order.*", "*", true},
		{"direct", "order.*", "order.created", false}, {"direct", "order.created", "order.*", true}, {"", "a", "a", true}, {"fanout", "", "x", true},
	} {
		if got := bindingTakes(c.kind, c.binding, c.key); got != c.want {
			t.Errorf("%s %q takes %q: %v", c.kind, c.binding, c.key, got)
		}
	}
}

func TestWhatFeedsAQueue(t *testing.T) {
	dir := t.TempDir()
	defs := `{"exchanges": [{"name": "orders", "type": "topic"}, {"name": "all", "type": "fanout"}],
		"bindings": [{"source": "orders", "destination": "all", "destination_type": "exchange", "routing_key": "order.#"},
			{"source": "all", "destination": "orders", "destination_type": "exchange", "routing_key": "#"},
			{"source": "all", "destination": "audit", "destination_type": "queue", "routing_key": ""},
			{"source": "orders", "destination": "refunds", "destination_type": "queue", "routing_key": "refund.*"}]}`
	if err := os.WriteFile(filepath.Join(dir, "defs.json"), []byte(defs), 0o644); err != nil {
		t.Fatal(err)
	}
	m := &model.Service{}
	m.Provides.Events = []model.Event{{RabbitMQ: "orders/order.created"}, {RabbitMQ: "orders/refund.asked"}, {RabbitMQ: "code/x"}, {RabbitMQ: "direct-queue"}, {SQS: "s"}}
	m.Requires.Infra = map[string]model.InfraRequirement{"rabbitmq": {Definitions: "defs.json"}}
	r := routesOf(&model.LoadedWorkspace{Services: map[string]*model.LoadedService{"a": {Name: "a", Dir: dir, Manifest: m}}})
	for _, c := range []struct {
		reads model.Consumption
		want  string
	}{
		{model.Consumption{RabbitMQ: "audit"}, "[{rabbitmq orders/order.created}]"},
		{model.Consumption{RabbitMQ: "refunds"}, "[{rabbitmq orders/refund.asked}]"},
		{model.Consumption{RabbitMQ: "mine"}, "[]"},
		{model.Consumption{RabbitMQ: "mine", From: "code/*"}, "[{rabbitmq code/x}]"},
		{model.Consumption{RabbitMQ: "mine", From: "other/y"}, "[{rabbitmq other/y}]"},
		{model.Consumption{SQS: "s"}, "[]"},
	} {
		if got := fmt.Sprint(r.feeds(c.reads)); got != c.want {
			t.Errorf("%+v: %s, want %s", c.reads, got, c.want)
		}
	}
}

func TestTheShippingExampleIsConnected(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "shipping", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	got := viewOfService(lw, routesOf(lw), lw.MustService("shipping")).Consumes
	if fmt.Sprint(got) != "[{{rabbitmq shipping-orders} [{rabbitmq orders/order.created}]}]" {
		t.Errorf("%v", got)
	}
}
