package render_test

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/render"
)

func loadAcme(t *testing.T) *model.LoadedWorkspace {
	t.Helper()
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "acme", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return lw
}

func TestTemplates(t *testing.T) {
	got, err := infra.Render("jdbc:x/{{ database }}", map[string]string{"database": "orders"}, "t")
	if err != nil || got != "jdbc:x/orders" {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := infra.Render("{{nope}}", map[string]string{"a": "b"}, "t"); err == nil {
		t.Fatal("expected error")
	}
	if k := infra.TemplateKeys("{{a}}-{{b}}"); !reflect.DeepEqual(k, []string{"a", "b"}) {
		t.Fatalf("keys = %v", k)
	}
}

func TestOrdersEnvIsResolvedFromInfraAndServices(t *testing.T) {
	lw := loadAcme(t)
	env, err := render.ResolveEnv(lw, lw.MustService("orders"))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"SPRING_DATASOURCE_URL":          "jdbc:postgresql://postgres:5432/orders",
		"SPRING_KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
		// same URL whether payments/inventory are real or mocked
		"PAYMENTS_BASE_URL":  "http://payments:8080",
		"INVENTORY_BASE_URL": "http://inventory:8080",
	}
	for k, v := range want {
		if env[k] != v {
			t.Errorf("%s = %q, want %q", k, env[k], v)
		}
	}
	if !strings.Contains(env["JAVA_TOOL_OPTIONS"], "MaxRAMPercentage") {
		t.Error("static env missing")
	}
}

func TestOrdersOnlyRendersMocksBehindRealServiceNames(t *testing.T) {
	lw := loadAcme(t)
	src := plan.Source{Flow: "orders", Participants: []string{"orders"}, Uses: map[string][]string{"kafka": nil}, Entrypoint: "orders"}
	p, err := plan.Make(lw, src, plan.Options{Local: []string{"orders"}})
	if err != nil {
		t.Fatal(err)
	}
	objs, err := render.Render(lw, p, render.Options{Images: map[string]string{"orders": "sha256:123", "gateway": "sha256:123"}})
	if err != nil {
		t.Fatal(err)
	}
	y, err := k8s.ToYAML(objs)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"kind: Namespace", `CREATE DATABASE "orders"`, "redpanda", "wiremock/wiremock",
		"stoplight/prism", "create-payment.json", "envyard.io/image: sha256:123", "type: Recreate"} {
		if !strings.Contains(y, s) {
			t.Errorf("yaml missing %q", s)
		}
	}
	if strings.Contains(y, "redis:7") {
		t.Error("mocked payments must not bring redis")
	}

	svc := find(t, objs, "Service", "payments")
	sel := svc["spec"].(k8s.Object)["selector"]
	if !reflect.DeepEqual(sel, k8s.Object{k8s.LabelApp: "payments-mock"}) {
		t.Errorf("payments selector = %v", sel)
	}
	if typ := find(t, objs, "Service", "orders")["spec"].(k8s.Object)["type"]; typ != "NodePort" {
		t.Errorf("entrypoint type = %v", typ)
	}
}

func TestKindConfigMapsHostPort(t *testing.T) {
	cfg := render.KindConfig(8088, false)
	if !strings.Contains(cfg, "containerPort: 30080") || !strings.Contains(cfg, "hostPort: 8088") || !strings.Contains(cfg, `listenAddress: "127.0.0.1"`) {
		t.Fatal(cfg)
	}
	if strings.Contains(cfg, "containerdConfigPatches") {
		t.Fatal("no registry, no containerd patch")
	}
	if cfg := render.KindConfig(8088, true); !strings.Contains(cfg, `config_path = "/etc/containerd/certs.d"`) {
		t.Fatal(cfg)
	}
}

func TestPublishedImagesArePulledAgain(t *testing.T) {
	lw := loadAcme(t)
	src := plan.Source{Flow: "orders", Participants: []string{"orders", "payments"}, Entrypoint: "orders"}
	p, err := plan.Make(lw, src, plan.Options{Local: []string{"orders"}, ImageTag: "pr-42"})
	if err != nil {
		t.Fatal(err)
	}
	objs, err := render.Render(lw, p, render.Options{})
	if err != nil {
		t.Fatal(err)
	}
	container := func(name string) k8s.Object {
		d := find(t, objs, "Deployment", name)
		return d["spec"].(k8s.Object)["template"].(k8s.Object)["spec"].(k8s.Object)["containers"].([]any)[0].(k8s.Object)
	}
	if c := container("orders"); c["imagePullPolicy"] != "IfNotPresent" {
		t.Errorf("local build: %v", c["imagePullPolicy"])
	}
	if c := container("payments"); c["imagePullPolicy"] != "Always" || c["image"] != "ghcr.io/acme/payments:pr-42" {
		t.Errorf("published image: %v %v", c["image"], c["imagePullPolicy"])
	}
}

func find(t *testing.T, objs []k8s.Object, kind, name string) k8s.Object {
	t.Helper()
	for _, o := range objs {
		if k8s.Kind(o) == kind && k8s.Name(o) == name {
			return o
		}
	}
	t.Fatalf("%s/%s not rendered", kind, name)
	return nil
}

func TestWorkerRunsWithoutPortProbeOrProxy(t *testing.T) {
	lw, err := load.Workspace(filepath.Join("..", "..", "examples", "request-reply", "envyard-workspace.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	p, err := plan.Make(lw, plan.Source{Flow: "order", Participants: []string{"orders-api", "stock"}, Entrypoint: "orders-api"},
		plan.Options{Local: []string{"all"}})
	if err != nil {
		t.Fatal(err)
	}
	objs, err := render.Render(lw, p, render.Options{RuntimeImage: "runtime"})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, o := range objs {
		if strings.HasPrefix(k8s.Name(o), "stock") {
			names = append(names, k8s.Kind(o)+"/"+k8s.Name(o))
		}
	}
	if !reflect.DeepEqual(names, []string{"Deployment/stock"}) {
		t.Fatalf("objects of the worker = %v", names)
	}
	spec := find(t, objs, "Deployment", "stock")["spec"].(k8s.Object)
	c := spec["template"].(k8s.Object)["spec"].(k8s.Object)["containers"].([]any)[0].(k8s.Object)
	if c["readinessProbe"] != nil || c["ports"] != nil || spec["minReadySeconds"] == nil {
		t.Errorf("deployment = %v", spec)
	}
	find(t, objs, "Deployment", "orders-api-proxy")

	for _, o := range render.Base(objs) {
		if strings.HasPrefix(k8s.Name(o), "stock") || strings.HasPrefix(k8s.Name(o), "orders-api") {
			t.Errorf("%s/%s must wait for the infrastructure", k8s.Kind(o), k8s.Name(o))
		}
	}
	find(t, render.Base(objs), "Deployment", "kafka")
	find(t, render.Base(objs), "Deployment", "envyard-agent")
}
