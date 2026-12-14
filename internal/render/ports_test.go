package render_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/render"
)

func TestOtherPorts(t *testing.T) {
	lw := loadAcme(t)
	for _, name := range []string{"orders", "payments"} { // payments is a mock in this flow
		m := lw.MustService(name).Manifest
		m.MorePorts, m.HealthPort, m.Health = []int{9090, 9091}, 8081, "/ready"
	}
	p, err := plan.Make(lw, ordersFlow, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	objs, err := render.Render(lw, p, render.Options{RuntimeImage: "runtime:1"})
	if err != nil {
		t.Fatal(err)
	}
	services, pods := map[string]string{}, map[string]k8s.Object{}
	for _, o := range objs {
		switch k8s.Kind(o) {
		case "Service":
			var ports []any
			for _, p := range o["spec"].(k8s.Object)["ports"].([]any) {
				ports = append(ports, p.(k8s.Object)["port"])
			}
			services[k8s.Name(o)] = fmt.Sprint(ports)
		case "Deployment":
			pods[k8s.Name(o)] = k8s.Pod(o)["containers"].([]any)[0].(k8s.Object)
		}
	}
	for name, want := range map[string]string{
		"orders": "[8080 9901 9090 9091]", "orders-real": "[8080 9090 9091]",
		"payments": "[8080 9901]", "payments-real": "[8080]",
	} {
		if services[name] != want {
			t.Errorf("%s has %s, want %s", name, services[name], want)
		}
	}
	if got := fmt.Sprint(pods["orders"]["readinessProbe"].(k8s.Object)["httpGet"]); got != "map[path:/ready port:8081]" {
		t.Errorf("probe = %s", got)
	}
	if env := fmt.Sprint(pods["orders-proxy"]["env"]); !strings.Contains(env, "map[name:TCP value:9090 9091]") {
		t.Errorf("env = %s", env)
	}
}
