package render_test

import (
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Every capability can run another image: its first container is the server.
func TestTheWorkspaceChoosesTheImage(t *testing.T) {
	lw := loadAcme(t)
	lw.Workspace.Infra = map[string]model.InfraSpec{}
	for _, name := range infra.Names() {
		lw.Workspace.Infra[name] = model.InfraSpec{Image: "mirror.acme.com/" + name + ":1", Memory: "2Gi"}
		c, err := infra.In(lw, name)
		if err != nil {
			t.Fatal(err)
		}
		servers := 0
		for _, o := range c.Resources(nil) {
			if k8s.Kind(o) != "Deployment" {
				continue
			}
			servers++
			pod := k8s.Pod(o)
			server := pod["containers"].([]any)[0].(k8s.Object)
			if server["image"] != "mirror.acme.com/"+name+":1" || pod["imagePullSecrets"] == nil {
				t.Errorf("%s: %v", name, server["image"])
			}
			if got := server["resources"].(k8s.Object)["limits"].(k8s.Object)["memory"]; got != "2Gi" {
				t.Errorf("%s: memory %v", name, got)
			}
		}
		if servers != 1 {
			t.Errorf("%s has %d deployments", name, servers)
		}
	}
}
