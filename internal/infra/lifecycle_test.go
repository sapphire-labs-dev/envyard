package infra

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// fakeAgent writes down what it is asked.
type fakeAgent struct{ calls []string }

func (a *fakeAgent) call(format string, args ...any) error {
	a.calls = append(a.calls, fmt.Sprintf(format, args...))
	return nil
}

func (a *fakeAgent) CreateBuckets(b []string) error { return a.call("buckets %v", b) }
func (a *fakeAgent) CreateQueues(q []string) error  { return a.call("queues %v", q) }
func (a *fakeAgent) CreateDefinitions(d agentapi.Definitions) error {
	return a.call("definitions %d", len(d.Queues))
}
func (a *fakeAgent) CreateTopics(t map[string]int) ([]string, error) {
	return nil, a.call("topics %v", t)
}
func (a *fakeAgent) RegisterSchema(topic string, _ agentapi.Schema) error {
	if topic == "refused" {
		return errors.New("409")
	}
	return a.call("schema %s", topic)
}
func (a *fakeAgent) SetUpConsul(r agentapi.ConsulRequest) error {
	return a.call("consul %s", r.KV["k"])
}
func (a *fakeAgent) SQL(r agentapi.SQLRequest) (agentapi.SQLResult, error) {
	return agentapi.SQLResult{}, a.call("sql %s %s", r.URL, r.SQL)
}

func service(t *testing.T) *model.LoadedService {
	t.Helper()
	dir := t.TempDir()
	for name, text := range map[string]string{"t.sql": "CREATE", "rabbit.json": `{"queues":[{"name":"q"}]}`} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return &model.LoadedService{Name: "my-svc", Dir: dir, Manifest: &model.Service{
		Port:     8080,
		Consumes: []model.Consumption{{SQS: "in"}, {RabbitMQ: "q"}, {Topic: "t"}},
		Provides: model.Provides{Events: []model.Event{{SQS: "out"}}},
		Requires: model.Requires{Infra: map[string]model.InfraRequirement{
			"postgres": {}, "redis": {}, "kafka": {}, "sqs": {},
			"cratedb": {Database: "doc", Scripts: []string{"t.sql"}}, "s3": {Buckets: []string{"b"}},
			"rabbitmq": {Definitions: "rabbit.json"}, "consul": {KV: map[string]string{"k": "{{secret.X}}"}},
		}},
	}}
}

func TestLifecycle(t *testing.T) {
	s := service(t)
	needed := Needed([]*model.LoadedService{s, s})
	want := map[string][]string{"postgres": {"my_svc"}, "redis": nil, "kafka": nil, "sqs": {"in", "out"}, "cratedb": {"doc"},
		"s3": {"b"}, "rabbitmq": {"q"}, "consul": nil}
	if !reflect.DeepEqual(needed, want) {
		t.Errorf("needed = %v", needed)
	}

	agent, said := &fakeAgent{}, []string{}
	var reset agentapi.ResetRequest
	for _, name := range model.SortedKeys(needed) {
		f := Flow{Contents: needed[name], Real: []*model.LoadedService{s}, Services: []*model.LoadedService{s}, Topics: map[string]int{"t": 2},
			Schemas: Schemas{Topics: []string{"json", "avro", "refused"}, Of: func(topic string) (*agentapi.Schema, error) {
				if topic == "json" {
					return nil, nil
				}
				return &agentapi.Schema{}, nil
			}},
			Secrets: func(v string) string { return strings.ReplaceAll(v, "{{secret.X}}", "hidden") },
			Log:     func(l string) { said = append(said, l) }}
		// a workspace that changes the image does not lose the rest
		for _, c := range []Capability{all[name], custom{Capability: all[name]}} {
			if p, ok := As[Preparer](c); ok && c == all[name] {
				if err := p.Prepare(agent, f); err != nil {
					t.Fatal(err)
				}
			}
			if _, plain := As[Resetter](all[name]); plain {
				if _, ok := As[Resetter](c); !ok {
					t.Errorf("%s lost its reset", name)
				}
			}
		}
		if r, ok := As[Resetter](all[name]); ok {
			if err := r.Reset(f, &reset); err != nil {
				t.Fatal(err)
			}
		}
	}
	calls := []string{"consul hidden", "sql crate://crate@cratedb:5432/doc CREATE", "schema avro", "topics map[t:2]", "definitions 1",
		"buckets [b]", "queues [in out]"}
	if !reflect.DeepEqual(agent.calls, calls) {
		t.Errorf("calls = %q", agent.calls)
	}
	if text := strings.Join(said, "\n"); !strings.Contains(text, "warning: the schema of refused was not registered: 409") || strings.Contains(text, "hidden") {
		t.Errorf("said:\n%s", text)
	}
	if len(reset.Databases) != 2 || !reset.Kafka || !reset.S3 || !reset.SQS || reset.Redis != "redis:6379" ||
		len(reset.RabbitMQ) != 1 || string(reset.Consul.KV["k"]) != "hidden" {
		t.Errorf("reset = %+v", reset)
	}
}
