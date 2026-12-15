package execx

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Annotations of a deployment that a scenario restarted.
const (
	annotationEnv       = "envyard.io/env-before" // the variables that it had
	annotationRestarted = "envyard.io/restarted"
)

// Restart replaces the pod of a deployment, with some environment variables changed (nil: without it). It remembers what
// they were, for RestoreEnv.
func (c Cluster) Restart(ctx context.Context, deployment string, env map[string]*string) error {
	out, ok := c.kubectl(ctx, "get", "deployment", deployment, "-o", "json")
	var d k8s.Object
	if !ok || json.Unmarshal([]byte(out), &d) != nil {
		return model.Errorf("cannot restart [%s]: %s", deployment, cut(out, 300))
	}
	if err := changeEnv(d, env); err != nil {
		return err
	}
	return c.replace(ctx, deployment, d)
}

// RestoreEnv gives back what Restart changed, and returns the deployments that had something.
func (c Cluster) RestoreEnv(ctx context.Context) ([]string, error) {
	out, ok := c.kubectl(ctx, "get", "deployments", "-o", "json")
	var list struct{ Items []k8s.Object }
	if !ok || json.Unmarshal([]byte(out), &list) != nil {
		return nil, model.Errorf("cannot see the services of the cluster %s: %s", c.Name, cut(out, 300))
	}
	var names []string
	for _, d := range list.Items {
		if !restoreEnv(d) {
			continue
		}
		if err := c.replace(ctx, k8s.Name(d), d); err != nil {
			return names, err
		}
		names = append(names, k8s.Name(d))
	}
	return names, nil
}

// replace goes through the standard input, and neither the command nor its output is shown: the variables may be secret.
func (c Cluster) replace(ctx context.Context, name string, d k8s.Object) error {
	delete(d, "status")
	delete(object(d, "metadata"), "resourceVersion") // its status changes all the time
	b, err := json.Marshal(d)
	if err != nil {
		return err
	}
	cmd := c.command(ctx, "kubectl", c.Args("replace", "-f", "-")...)
	cmd.Stdin = bytes.NewReader(b)
	if err := cmd.Run(); err != nil {
		return model.Errorf("cannot restart [%s]: kubectl replace failed (%v)", name, err)
	}
	return nil
}

// object is an object inside another one, which is created if it is not there.
func object(o k8s.Object, name string) map[string]any {
	inner, ok := o[name].(map[string]any)
	if !ok {
		inner = map[string]any{}
		o[name] = inner
	}
	return inner
}

func containerOf(d k8s.Object) (map[string]any, bool) {
	list, _ := object(object(object(d, "spec"), "template"), "spec")["containers"].([]any)
	if len(list) == 0 {
		return nil, false
	}
	c, ok := list[0].(map[string]any)
	return c, ok
}

func changeEnv(d k8s.Object, env map[string]*string) error {
	c, ok := containerOf(d)
	if !ok {
		return model.Errorf("[%s] has no container", k8s.Name(d))
	}
	notes := object(object(object(object(d, "spec"), "template"), "metadata"), "annotations")
	notes[annotationRestarted] = time.Now().UTC().Format(time.RFC3339Nano)
	if len(env) == 0 {
		return nil
	}
	vars, _ := c["env"].([]any)
	own := object(object(d, "metadata"), "annotations")
	if _, changed := own[annotationEnv]; !changed {
		b, err := json.Marshal(vars)
		if err != nil {
			return err
		}
		own[annotationEnv] = string(b)
	}
	vars = slices.DeleteFunc(slices.Clone(vars), func(v any) bool {
		one, _ := v.(map[string]any)
		name, _ := one["name"].(string)
		_, changes := env[name]
		return changes
	})
	for _, name := range slices.Sorted(maps.Keys(env)) {
		if value := env[name]; value != nil {
			vars = append(vars, map[string]any{"name": name, "value": *value})
		}
	}
	c["env"] = vars
	return nil
}

func restoreEnv(d k8s.Object) bool {
	own := object(object(d, "metadata"), "annotations")
	before, changed := own[annotationEnv].(string)
	c, ok := containerOf(d)
	if !changed || !ok {
		return false
	}
	var vars []any
	if json.Unmarshal([]byte(before), &vars) != nil {
		return false
	}
	delete(own, annotationEnv)
	c["env"] = vars
	return true
}
