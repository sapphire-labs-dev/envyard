package execx

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Cluster is one kind cluster plus its kubectl context.
type Cluster struct {
	Name string
	Out  io.Writer // the commands that change it and what they print
}

// Context is the kubectl context kind creates for the cluster.
func (c Cluster) Context() string { return "kind-" + c.Name }

// Exists reports whether kind knows the cluster. Not being able to tell is an error: the cluster may be there.
func (c Cluster) Exists(ctx context.Context) (bool, error) {
	out, ok := Capture(ctx, "kind", "get", "clusters")
	if !ok {
		return false, model.Errorf("cannot list the kind clusters; is Docker running? (%s)", cut(out, 300))
	}
	for _, l := range strings.Split(out, "\n") {
		if strings.TrimSpace(l) == c.Name {
			return true, nil
		}
	}
	return false, nil
}

// Create creates the cluster from a kind config file and waits for its control plane.
func (c Cluster) Create(ctx context.Context, kindConfig string) error {
	err := run(ctx, c.Out, "", "kind", "create", "cluster", "--name", c.Name, "--config", kindConfig, "--wait", "120s")
	if err != nil && ctx.Err() != nil { // half a cluster would look like one to the next run
		_ = c.Delete(context.WithoutCancel(ctx))
	}
	return err
}

// Delete deletes the cluster and everything in it.
func (c Cluster) Delete(ctx context.Context) error {
	return run(ctx, c.Out, "", "kind", "delete", "cluster", "--name", c.Name)
}

// Active is the flow deployed in the namespace ("" if none) and its shape (see render.Render). One that is being
// deleted has no shape.
func (c Cluster) Active(ctx context.Context) (flow, shape string) {
	out, ok := c.kubectl(ctx, "get", "namespace", k8s.Namespace, "-o", "json")
	var ns k8s.Object
	if !ok || json.Unmarshal([]byte(out), &ns) != nil {
		return "", ""
	}
	if meta, _ := ns["metadata"].(map[string]any); meta["deletionTimestamp"] == nil {
		shape = k8s.Annotation(ns, k8s.AnnotationShape)
	}
	return k8s.Annotation(ns, k8s.AnnotationFlow), shape
}

// DeleteNamespace deletes the namespace of the active flow and waits until it is gone. Its pods get a second to stop:
// some ignore that they are asked to, and Kubernetes would wait for them for 30.
func (c Cluster) DeleteNamespace(ctx context.Context) error {
	if err := run(ctx, c.Out, "", "kubectl", "--context", c.Context(), "delete", "namespace", k8s.Namespace, "--wait=false"); err != nil {
		return err
	}
	c.kubectl(ctx, "delete", "pods", "--all", "--grace-period=1", "--wait=false") // only to go faster
	if out, ok := Capture(ctx, "kubectl", "--context", c.Context(), "wait", "--for=delete", "namespace/"+k8s.Namespace, "--timeout=180s"); !ok {
		return model.Errorf("the namespace %s of the cluster %s was not deleted: %s", k8s.Namespace, c.Name, out)
	}
	return nil
}

// Apply applies a manifests file.
func (c Cluster) Apply(ctx context.Context, file string) error {
	return run(ctx, c.Out, "", "kubectl", "--context", c.Context(), "apply", "-f", file)
}

// ApplySecret applies a manifest with secrets, which only goes through the standard input: neither the command nor
// its output is shown.
func (c Cluster) ApplySecret(ctx context.Context, manifest []byte) error {
	cmd := command(ctx, "kubectl", "--context", c.Context(), "apply", "--server-side", "--force-conflicts", "-f", "-")
	cmd.Stdin = bytes.NewReader(manifest)
	if err := cmd.Run(); err != nil {
		return model.Errorf("cannot give the logins and secrets to the cluster %s: kubectl apply failed (%v)", c.Name, err)
	}
	return nil
}

// Status prints the deployments, pods and services of the flow namespace.
func (c Cluster) Status(ctx context.Context) error {
	return run(ctx, c.Out, "", "kubectl", "--context", c.Context(), "-n", k8s.Namespace,
		"get", "deployments,pods,services", "-o", "wide")
}
