package render_test

import (
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/render"
)

var ordersFlow = plan.Source{Flow: "orders", Participants: []string{"orders"}, Topics: []string{"order-created"}, Entrypoint: "orders"}

func TestShape(t *testing.T) {
	lw := loadAcme(t)
	shape := func(buildID string, o plan.Options) string {
		t.Helper()
		p, err := plan.Make(lw, ordersFlow, o)
		if err != nil {
			t.Fatal(err)
		}
		objs, err := render.Render(lw, p, render.Options{BuildID: buildID, RuntimeImage: "runtime:" + buildID})
		if err != nil {
			t.Fatal(err)
		}
		return k8s.Annotation(objs[0], k8s.AnnotationShape)
	}
	first := shape("1", plan.Options{})
	if first == "" || shape("2", plan.Options{}) != first {
		t.Error("a new build keeps the environment")
	}
	if shape("1", plan.Options{With: []string{"payments"}}) == first {
		t.Error("a mock that becomes real leaves the mock running")
	}
	infra := lw.MustService("orders").Manifest.Requires.Infra
	pg := infra["postgres"]
	pg.Database = "other"
	infra["postgres"] = pg
	if shape("1", plan.Options{}) == first {
		t.Error("a new database is only created in a new Postgres")
	}
}

// Kubernetes would give REDIS_PORT=tcp://... to the services.
func TestNoServiceLinks(t *testing.T) {
	lw := loadAcme(t)
	p, err := plan.Make(lw, ordersFlow, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	objs, err := render.Render(lw, p, render.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range objs {
		if k8s.Kind(o) != "Deployment" {
			continue
		}
		pod := o["spec"].(k8s.Object)["template"].(k8s.Object)["spec"].(k8s.Object)
		if pod["enableServiceLinks"] != false {
			t.Errorf("%s has service links", k8s.Name(o))
		}
	}
}
