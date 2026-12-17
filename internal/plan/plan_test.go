package plan_test

import (
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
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

// source derives the plan input from the example's .flowyard files, like the CLI does.
func source(t *testing.T, lw *model.LoadedWorkspace, flow string) plan.Source {
	t.Helper()
	cat, err := flowyard.Load(lw, []string{acmeDir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	fl, err := cat.Get(flow)
	if err != nil {
		t.Fatal(err)
	}
	return plan.Source{Flow: fl.Name, Origin: fl.Origin(), Participants: fl.Participants(),
		Uses: fl.Uses(), Entrypoint: fl.Entrypoint(), Observed: fl.Observed()}
}

func modes(p *plan.Plan) map[string]plan.Mode {
	m := map[string]plan.Mode{}
	for _, s := range p.Services {
		m[s.Name] = s.Mode
	}
	return m
}

func mustPlan(t *testing.T, flow string, o plan.Options) *plan.Plan {
	t.Helper()
	lw := loadAcme(t)
	p, err := plan.Make(lw, source(t, lw, flow), o)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestExampleWorkspaceIsValid(t *testing.T) {
	r := load.Validate(loadAcme(t))
	if !r.OK() || len(r.Warnings) > 0 {
		t.Fatalf("errors=%v warnings=%v", r.Errors, r.Warnings)
	}
}

func TestCheckoutRunsScenarioParticipantsForReal(t *testing.T) {
	p := mustPlan(t, "checkout", plan.Options{})
	want := map[string]plan.Mode{
		"inventory": plan.Image, "gateway": plan.Image, "orders": plan.Image, "payments": plan.Image,
	}
	if got := modes(p); !reflect.DeepEqual(got, want) {
		t.Fatalf("modes = %v", got)
	}
	// D (notifications) only consumes payment-processed: not deployed, Envyard reads the topic itself
	if !reflect.DeepEqual(p.Skipped, []string{"notifications"}) {
		t.Fatalf("skipped = %v", p.Skipped)
	}
	if !reflect.DeepEqual(model.SortedKeys(p.Infra), []string{"kafka", "postgres", "redis"}) {
		t.Fatalf("infra = %v", p.Infra)
	}
	if p.Entrypoint != "gateway" {
		t.Fatalf("entrypoint = %s", p.Entrypoint)
	}
	if !strings.Contains(p.Origin, "checkout.flowyard") {
		t.Fatalf("origin = %s", p.Origin)
	}
}

func TestOrdersFlowMocksWhatScenariosDoNotObserve(t *testing.T) {
	p := mustPlan(t, "orders", plan.Options{Local: []string{"orders"}})
	want := map[string]plan.Mode{"orders": plan.Local, "inventory": plan.MockOpenAPI, "payments": plan.MockWireMock}
	if got := modes(p); !reflect.DeepEqual(got, want) {
		t.Fatalf("modes = %v", got)
	}
	// mocked payments must not pull redis in
	if !reflect.DeepEqual(model.SortedKeys(p.Infra), []string{"kafka", "postgres"}) {
		t.Fatalf("infra = %v", p.Infra)
	}
	if !reflect.DeepEqual(p.Infra["postgres"], []string{"orders"}) {
		t.Fatalf("databases = %v", p.Infra["postgres"])
	}
	if p.Services[0].Image != "ghcr.io/acme/orders:envyard-dev" {
		t.Fatalf("image = %s", p.Services[0].Image)
	}
}

func TestKafkaComesFromScenariosEvenWithoutServiceRequirement(t *testing.T) {
	lw := loadAcme(t)
	// inventory needs no infra, but the scenario reads a topic
	p, err := plan.Make(lw, plan.Source{Flow: "x", Participants: []string{"inventory"}, Uses: map[string][]string{"kafka": nil}}, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.Infra["kafka"]; !ok || len(p.Infra) != 1 {
		t.Fatalf("infra = %v", p.Infra)
	}
}

func TestMockingAnObservedServiceWarns(t *testing.T) {
	p := mustPlan(t, "checkout", plan.Options{Mock: []string{"payments"}})
	if modes(p)["payments"] != plan.MockWireMock {
		t.Fatalf("modes = %v", modes(p))
	}
	if len(p.Warnings) != 1 || !strings.Contains(p.Warnings[0], "--mock payments") {
		t.Fatalf("warnings = %v", p.Warnings)
	}
	if _, ok := p.Infra["redis"]; ok {
		t.Fatal("redis should not be needed when payments is mocked")
	}
}

func TestWithLocalAllAndTag(t *testing.T) {
	p := mustPlan(t, "orders", plan.Options{Local: []string{"all"}, With: []string{"payments"}, ImageTag: "pr-42"})
	m := modes(p)
	if m["orders"] != plan.Local || m["payments"] != plan.Local || m["inventory"] != plan.MockOpenAPI {
		t.Fatalf("modes = %v", m)
	}
	p = mustPlan(t, "checkout", plan.Options{ImageTag: "pr-42"})
	if p.Services[0].Image != "ghcr.io/acme/inventory:pr-42" {
		t.Fatalf("image = %s", p.Services[0].Image)
	}
}

func TestLocalMustBeReal(t *testing.T) {
	lw := loadAcme(t)
	_, err := plan.Make(lw, source(t, lw, "orders"), plan.Options{Local: []string{"inventory"}})
	if err == nil || !strings.Contains(err.Error(), "--with inventory") {
		t.Fatalf("err = %v", err)
	}
}

func TestUnknownFlowListsAvailable(t *testing.T) {
	lw := loadAcme(t)
	cat, err := flowyard.Load(lw, []string{acmeDir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = cat.Get("nope")
	if err == nil || !strings.Contains(err.Error(), "checkout, orders") {
		t.Fatalf("err = %v", err)
	}
}

func TestFlowWithErrorsIsRefused(t *testing.T) {
	lw := loadAcme(t)
	cat, err := flowyard.Load(lw, []string{filepath.Join("testdata", "broken.flowyard")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = cat.Get("broken")
	if err == nil || !strings.Contains(err.Error(), "fix them first") {
		t.Fatalf("err = %v", err)
	}
}

func TestPerServiceTag(t *testing.T) {
	lw := loadAcme(t)
	src := plan.Source{Flow: "checkout", Participants: []string{"gateway", "orders", "payments", "inventory"}, Entrypoint: "gateway"}
	p, err := plan.Make(lw, src, plan.Options{Local: []string{"orders"}, ImageTag: "main", Tags: map[string]string{"payments": "pr-42"}})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"payments":  "ghcr.io/acme/payments:pr-42",
		"gateway":   "ghcr.io/acme/gateway:main",
		"orders":    "ghcr.io/acme/orders:" + plan.LocalTag,
		"inventory": "ghcr.io/acme/inventory:main",
	}
	for _, s := range p.Services {
		if want[s.Name] != s.Image {
			t.Errorf("%s: image %s, want %s", s.Name, s.Image, want[s.Name])
		}
	}
	if _, err := plan.Make(lw, src, plan.Options{Tags: map[string]string{"nope": "x"}}); err == nil {
		t.Error("unknown service in --tag must fail")
	}
}

func TestVersionOfTheWorkspace(t *testing.T) {
	lw := loadAcme(t)
	lw.Workspace.Defaults.ImageTag = ""
	lw.Workspace.ApplyDefaults()
	ref := lw.Workspace.Services["payments"]
	ref.Version = "6.0.1-SNAPSHOT"
	lw.Workspace.Services["payments"] = ref
	src := plan.Source{Flow: "checkout", Participants: []string{"payments", "inventory"}}
	for _, c := range []struct {
		opt                 plan.Options
		payments, inventory string
	}{
		{plan.Options{}, "6.0.1-SNAPSHOT", "latest"},
		{plan.Options{ImageTag: "2.0.0"}, "2.0.0", "2.0.0"},
		{plan.Options{ImageTag: "2.0.0", Tags: map[string]string{"payments": "3"}}, "3", "2.0.0"},
		{plan.Options{Local: []string{"payments"}}, plan.LocalTag, "latest"},
	} {
		p, err := plan.Make(lw, src, c.opt)
		if err != nil {
			t.Fatal(err)
		}
		if a, b := p.Services[0].Image, p.Services[1].Image; a != "ghcr.io/acme/payments:"+c.payments || b != "ghcr.io/acme/inventory:"+c.inventory {
			t.Errorf("%+v: %s and %s", c.opt, a, b)
		}
	}
	ref.Version = "feature/jira-12345"
	lw.Workspace.Services["payments"] = ref
	if r := load.Validate(lw); len(r.Errors) != 1 || !strings.Contains(r.Errors[0], "a branch goes in 'ref'") {
		t.Errorf("errors = %v", r.Errors)
	}
}

func TestConsumersAndWhoFeedsThem(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "request-reply", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	local := plan.Options{Local: []string{"all"}}
	make := func(src plan.Source) *plan.Plan {
		t.Helper()
		p, err := plan.Make(lw, src, local)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}

	// only orders-api: it would wait forever for a reply that nobody sends
	p := make(plan.Source{Flow: "order", Participants: []string{"orders-api"}})
	if len(p.Warnings) != 1 || !strings.Contains(p.Warnings[0], "orders-api consumes (order-result)") ||
		!strings.Contains(p.Warnings[0], "--with billing") {
		t.Errorf("warnings = %v", p.Warnings)
	}
	if !reflect.DeepEqual(p.Topics, map[string]int{"order-result": 3}) ||
		!reflect.DeepEqual(p.Consumers, []plan.Consumer{{Service: "orders-api", From: model.Address{Broker: model.Kafka, Name: "order-result"}}}) {
		t.Errorf("topics = %v, consumers = %v", p.Topics, p.Consumers)
	}

	if p := make(plan.Source{Flow: "order", Participants: []string{"orders-api", "stock", "billing"}}); len(p.Warnings) != 0 {
		t.Errorf("the whole chain runs, but: %v", p.Warnings)
	}
	if p := make(plan.Source{Flow: "order", Participants: []string{"stock"}, Sent: map[string][]string{"kafka": {"order-requested"}}}); len(p.Warnings) != 0 {
		t.Errorf("Envyard publishes the topic itself, but: %v", p.Warnings)
	}
}

func TestKafkaMocksStandInForPublishers(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "request-reply", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	src := plan.Source{Flow: "x", Participants: []string{"orders-api"}, MockedOn: []string{"order-requested"}, MockedTo: []string{"order-result"}}
	p, err := plan.Make(lw, src, plan.Options{Local: []string{"all"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Warnings) != 0 || !reflect.DeepEqual(p.Topics, map[string]int{"order-requested": 1, "order-result": 3}) {
		t.Errorf("warnings = %v, topics = %v", p.Warnings, p.Topics)
	}
	src.Participants = []string{"orders-api", "billing"}
	src.Sent = map[string][]string{"kafka": {"stock-reserved"}}
	if p, err = plan.Make(lw, src, plan.Options{Local: []string{"all"}}); err != nil {
		t.Fatal(err)
	}
	if len(p.Warnings) != 1 || !strings.Contains(p.Warnings[0], "billing also runs for real") {
		t.Errorf("warnings = %v", p.Warnings)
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

func TestQueuesInThePlan(t *testing.T) {
	lw := queues(t)
	p, err := plan.Make(lw, plan.Source{Flow: "x", Participants: []string{"shipping"}, Uses: map[string][]string{"rabbitmq": nil}}, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(p.Infra) != "map[rabbitmq:[shipping-orders] sqs:[labels]]" || len(p.Consumers) != 1 || len(p.Topics) != 0 || len(p.Warnings) != 0 {
		t.Errorf("infra %v, consumers %v, topics %v, warnings %v", p.Infra, p.Consumers, p.Topics, p.Warnings)
	}
	// nobody sends what printer reads, unless the scenarios do
	for _, c := range []struct {
		sent     []string
		warnings int
	}{{nil, 1}, {[]string{"labels"}, 0}} {
		p, err = plan.Make(lw, plan.Source{Flow: "x", Participants: []string{"printer"}, Uses: map[string][]string{"sqs": c.sent}, Sent: map[string][]string{"sqs": c.sent}}, plan.Options{Local: []string{"all"}})
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Warnings) != c.warnings || fmt.Sprint(p.Infra) != "map[sqs:[labels labels-printed.fifo]]" {
			t.Errorf("%v: infra %v, warnings %v", c.sent, p.Infra, p.Warnings)
		}
	}
}

// A calls B and B calls C. If the scenarios only look at A and C, B is a mock, and C waits for nothing.
func TestAMockInTheMiddleWarns(t *testing.T) {
	lw := loadAcme(t)
	src := plan.Source{Flow: "x", Participants: []string{"gateway", "payments"}}
	warned := func(o plan.Options) string {
		p, err := plan.Make(lw, src, o)
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(p.Warnings, "\n")
	}
	if got := warned(plan.Options{}); !strings.Contains(got, "orders is a mock, so it never calls payments") || !strings.Contains(got, "--with orders") {
		t.Errorf("warnings = %s", got)
	}
	if got := warned(plan.Options{With: []string{"orders"}}); strings.Contains(got, "is a mock") {
		t.Errorf("warnings = %s", got)
	}
}

func TestWhatIsDeployedNeedsNoPublishedImage(t *testing.T) {
	lw := &model.LoadedWorkspace{Workspace: &model.Workspace{}, Services: map[string]*model.LoadedService{
		"a": {Name: "a", Manifest: &model.Service{Name: "a", Port: 8080, Image: &model.Image{Build: &model.Build{Type: "dockerfile"}}}}}}
	src := plan.Source{Flow: "x", Participants: []string{"a"}}
	if _, err := plan.Make(lw, src, plan.Options{}); err == nil {
		t.Error("to deploy it, it has to be built")
	}
	p, err := plan.Make(lw, src, plan.Options{Deployed: true})
	if err != nil || len(p.Local()) != 1 {
		t.Errorf("%v, %+v", err, p)
	}
}
