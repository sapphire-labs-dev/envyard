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

// Another product behind the same name is started in its own way.
func TestTheImageSaysWhichProductItIs(t *testing.T) {
	lw := loadAcme(t)
	for image, want := range map[string]string{
		"apache/kafka:3.9.1":                          "http://schema-registry:8081",
		"mirror.acme.com/confluentinc/cp-kafka:7.8.0": "http://schema-registry:8081",
		"mirror.acme.com/redpanda:v25":                "http://kafka:8081",
	} {
		lw.Workspace.Infra = map[string]model.InfraSpec{"kafka": {Image: image}}
		c, err := infra.In(lw, "kafka")
		if err != nil {
			t.Fatal(err)
		}
		user, _ := infra.As[infra.AgentUser](c)
		server := k8s.Pod(c.Resources(nil)[0])["containers"].([]any)[0].(k8s.Object)
		if got := c.Outputs("", "")["schemaRegistryUrl"]; got != want || user.AgentEnv(infra.Flow{})["SCHEMA_REGISTRY"] != want || server["image"] != image {
			t.Errorf("%s: registry %s, image %v", image, got, server["image"])
		}
	}
	lw.Workspace.Infra = map[string]model.InfraSpec{"mysql": {Image: "mariadb:11.4"}}
	c, _ := infra.In(lw, "mysql")
	if got := c.Outputs("a-b", "")["jdbcUrl"]; got != "jdbc:mariadb://mysql:3306/a_b" {
		t.Error(got)
	}
}
