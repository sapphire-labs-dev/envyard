package render

import (
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/secret"
)

// TakeSecrets changes the environment variables that use {{secret.NAME}} to references to the Secret of the flow, so the
// manifests that Envyard writes to disk never have the values. It returns what goes in that Secret, still without the
// values: key -> template. The build id makes the pods start again, since their manifest does not show a new value.
func TakeSecrets(objs []k8s.Object, buildID string) map[string]string {
	out := map[string]string{}
	for _, o := range objs {
		if k8s.Kind(o) != "Deployment" {
			continue
		}
		template := o["spec"].(k8s.Object)["template"].(k8s.Object)
		uses := false
		for _, c := range template["spec"].(k8s.Object)["containers"].([]any) {
			env, _ := c.(k8s.Object)["env"].([]any)
			for _, e := range env {
				v := e.(k8s.Object)
				text, _ := v["value"].(string)
				if len(secret.Names(text)) == 0 {
					continue
				}
				key := k8s.Name(o) + "." + v["name"].(string)
				out[key], uses = text, true
				delete(v, "value")
				v["valueFrom"] = k8s.Object{"secretKeyRef": k8s.Object{"name": k8s.FlowSecret, "key": key}}
			}
		}
		if uses {
			meta := template["metadata"].(k8s.Object)
			notes, _ := meta["annotations"].(map[string]string)
			all := map[string]string{"envyard.io/secrets": buildID}
			for k, v := range notes {
				all[k] = v
			}
			meta["annotations"] = all
		}
	}
	return out
}
