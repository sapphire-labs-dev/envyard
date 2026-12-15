package infra

import (
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// custom is a capability of Envyard with the image or the memory that the workspace chooses.
type custom struct {
	Capability
	spec model.InfraSpec
}

// Resources are those of the capability, whose first Deployment is the server.
func (c custom) Resources(databases []string) []k8s.Object {
	objs := c.Capability.Resources(databases)
	for _, o := range objs {
		if k8s.Kind(o) != "Deployment" {
			continue
		}
		pod := k8s.Pod(o)
		server := pod["containers"].([]any)[0].(k8s.Object)
		if c.spec.Image != "" {
			server["image"] = c.spec.Image
			pod["imagePullSecrets"] = []any{k8s.Object{"name": k8s.PullSecret}} // it may come from the company registry
		}
		if c.spec.Memory != "" {
			server["resources"] = k8s.Resources(c.spec.Memory, "")
		}
		break
	}
	return objs
}
