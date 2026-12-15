package execx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Cluster is one kind cluster, and the namespace of a flow in it. Envyard reaches it with a kubeconfig of its own: it
// neither reads nor changes the one of the user, whose current context may be a cluster that matters.
type Cluster struct {
	Name      string
	Namespace string
	Out       io.Writer // the commands that change it and what they print
}

// ClusterOf is the cluster of a workspace.
func ClusterOf(c model.Cluster, out io.Writer) Cluster {
	return Cluster{Name: c.Name, Namespace: c.Namespace, Out: out}
}

// Context is the kubectl context kind creates for the cluster.
func (c Cluster) Context() string { return "kind-" + c.Name }

// Kubeconfig is the file that reaches this cluster, and no other.
func (c Cluster) Kubeconfig() (string, error) {
	dir, err := os.UserCacheDir()
	if err != nil {
		return "", err
	}
	dir = filepath.Join(dir, "envyard", "kube")
	return filepath.Join(dir, c.Name+".yaml"), os.MkdirAll(dir, 0o700)
}

// command is kind or kubectl with the kubeconfig of the cluster.
func (c Cluster) command(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := command(ctx, name, args...)
	file, err := c.Kubeconfig()
	if err != nil {
		cmd.Err = err // never without it: it would take the one of the user
	}
	cmd.Env = append(cmd.Env, "KUBECONFIG="+file)
	return cmd
}

func (c Cluster) run(ctx context.Context, name string, args ...string) error {
	return show(c.Out, c.command(ctx, name, args...), name, args...)
}

// Args are the arguments of a kubectl command that works on the namespace.
func (c Cluster) Args(args ...string) []string {
	return append([]string{"--context", c.Context(), "-n", c.Namespace}, args...)
}

// Kubectl is a kubectl command of the user, which only reaches this cluster.
func (c Cluster) Kubectl(ctx context.Context, args ...string) *exec.Cmd {
	return c.command(ctx, "kubectl", c.Args(args...)...)
}

// Exists reports whether kind knows the cluster. Not being able to tell is an error: the cluster may be there.
func (c Cluster) Exists(ctx context.Context) (bool, error) {
	out, ok := Capture(ctx, "kind", "get", "clusters")
	if !ok {
		return false, model.Errorf("cannot list the kind clusters; is Docker running? (%s)", cut(out, 300))
	}
	for _, l := range strings.Split(out, "\n") {
		if strings.TrimSpace(l) == c.Name {
			return true, c.reach(ctx)
		}
	}
	return false, nil
}

// reach gets the kubeconfig of a cluster that somebody else created: another user, or an older Envyard.
func (c Cluster) reach(ctx context.Context) error {
	file, err := c.Kubeconfig()
	if err != nil {
		return err
	}
	if _, err := os.Stat(file); err == nil {
		return nil
	}
	if out, ok := capture(c.command(ctx, "kind", "export", "kubeconfig", "--name", c.Name)); !ok {
		return model.Errorf("cannot get the kubeconfig of the cluster %s: %s", c.Name, cut(out, 300))
	}
	return nil
}

// HostPort is the port of this machine where the entrypoint of the flow answers; 0: it is not known.
func (c Cluster) HostPort(ctx context.Context, nodePort int) int {
	out, ok := Capture(ctx, "docker", "port", c.node(), fmt.Sprintf("%d/tcp", nodePort))
	if !ok {
		return 0
	}
	return portOf(out)
}

// portOf reads what "docker port" answers: an address in each line.
func portOf(answer string) int {
	line, _, _ := strings.Cut(answer, "\n")
	p, _ := strconv.Atoi(strings.TrimSpace(line[strings.LastIndex(line, ":")+1:]))
	return p
}

// Create creates the cluster from a kind config file and waits for its control plane.
func (c Cluster) Create(ctx context.Context, kindConfig string) error {
	err := c.run(ctx, "kind", "create", "cluster", "--name", c.Name, "--config", kindConfig, "--wait", "120s")
	if err != nil && ctx.Err() != nil { // half a cluster would look like one to the next run
		_ = c.Delete(context.WithoutCancel(ctx))
	}
	return err
}

// Delete deletes the cluster and everything in it.
func (c Cluster) Delete(ctx context.Context) error {
	err := c.run(ctx, "kind", "delete", "cluster", "--name", c.Name)
	if file, ferr := c.Kubeconfig(); err == nil && ferr == nil {
		_ = os.Remove(file)
	}
	return err
}

// Active is the flow deployed in the namespace ("" if none) and its shape (see render.Render). One that is being
// deleted has no shape.
func (c Cluster) Active(ctx context.Context) (flow, shape string) {
	out, ok := c.kubectl(ctx, "get", "namespace", c.Namespace, "-o", "json")
	var ns k8s.Object
	if !ok || json.Unmarshal([]byte(out), &ns) != nil {
		return "", ""
	}
	if meta, _ := ns["metadata"].(map[string]any); meta["deletionTimestamp"] == nil {
		shape = k8s.Annotation(ns, k8s.AnnotationShape)
	}
	return k8s.Annotation(ns, k8s.AnnotationFlow), shape
}

// Entrypoint is the service that people call in the active flow.
func (c Cluster) Entrypoint(ctx context.Context) (service string, port int, err error) {
	out, _ := c.kubectl(ctx, "get", "namespace", c.Namespace, "-o", "json")
	var ns k8s.Object
	if json.Unmarshal([]byte(out), &ns) == nil {
		name, number, _ := strings.Cut(k8s.Annotation(ns, k8s.AnnotationEntrypoint), ":")
		if port, err = strconv.Atoi(number); err == nil {
			return name, port, nil
		}
	}
	return "", 0, model.Errorf("no flow with an entrypoint is up in %s", c.Namespace)
}

// DeleteNamespace deletes the namespace of the active flow and waits until it is gone. Its pods get a second to stop:
// some ignore that they are asked to, and Kubernetes would wait for them for 30.
func (c Cluster) DeleteNamespace(ctx context.Context) error {
	if err := c.run(ctx, "kubectl", "--context", c.Context(), "delete", "namespace", c.Namespace, "--wait=false"); err != nil {
		return err
	}
	c.kubectl(ctx, "delete", "pods", "--all", "--grace-period=1", "--wait=false") // only to go faster
	if out, ok := capture(c.command(ctx, "kubectl", "--context", c.Context(), "wait", "--for=delete", "namespace/"+c.Namespace, "--timeout=180s")); !ok {
		return model.Errorf("the namespace %s of the cluster %s was not deleted: %s", c.Namespace, c.Name, out)
	}
	return nil
}

// Apply applies a manifests file.
func (c Cluster) Apply(ctx context.Context, file string) error {
	return c.run(ctx, "kubectl", "--context", c.Context(), "apply", "-f", file)
}

// ApplySecret applies a manifest with secrets, which only goes through the standard input: neither the command nor
// its output is shown.
func (c Cluster) ApplySecret(ctx context.Context, manifest []byte) error {
	cmd := c.command(ctx, "kubectl", "--context", c.Context(), "apply", "--server-side", "--force-conflicts", "-f", "-")
	cmd.Stdin = bytes.NewReader(manifest)
	if err := cmd.Run(); err != nil {
		return model.Errorf("cannot give the logins and secrets to the cluster %s: kubectl apply failed (%v)", c.Name, err)
	}
	return nil
}

// Limits are the memory limits of the containers in the namespace, as Kubernetes writes them.
func (c Cluster) Limits(ctx context.Context) ([]string, error) {
	out, ok := c.kubectl(ctx, "get", "deployments", "-o", "jsonpath={.items[*].spec.template.spec.containers[*].resources.limits.memory}")
	if !ok {
		return nil, model.Errorf("cannot see what the namespace %s uses: %s", c.Namespace, cut(out, 300))
	}
	return strings.Fields(out), nil
}

// NodeMemory is what the cluster has for pods, as Kubernetes writes it.
func (c Cluster) NodeMemory(ctx context.Context) (string, error) {
	out, ok := c.kubectl(ctx, "get", "nodes", "-o", "jsonpath={.items[0].status.allocatable.memory}")
	if !ok {
		return "", model.Errorf("cannot see the memory of the cluster %s: %s", c.Name, cut(out, 300))
	}
	return out, nil
}

// Status prints the deployments, pods and services of the flow namespace.
func (c Cluster) Status(ctx context.Context) error {
	return c.run(ctx, "kubectl", c.Args("get", "deployments,pods,services", "-o", "wide")...)
}
