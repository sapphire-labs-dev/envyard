// Package execx runs the external tools Envyard drives: kind, kubectl, docker, mvn.
package execx

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Windows reports whether we run on Windows.
var Windows = runtime.GOOS == "windows"

// Out receives the commands Envyard runs and their output: the terminal for the CLI, a live log for
// the UI. One operation drives the cluster at a time, so a single destination is enough.
var Out io.Writer = os.Stdout

// Which finds a tool on PATH.
func Which(tool string) (string, bool) {
	p, err := exec.LookPath(tool)
	return p, err == nil
}

// Run executes with inherited stdio and fails on a non-zero exit.
func Run(dir string, name string, args ...string) error {
	fmt.Fprintf(Out, "  $ %s %s\n", name, strings.Join(args, " "))
	if _, ok := Which(name); !ok {
		return model.Errorf("'%s' not found on PATH. Run 'envyard doctor'.", name)
	}
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Stdout, cmd.Stderr = Out, Out
	if Out == os.Stdout {
		cmd.Stdin = os.Stdin
	}
	if err := cmd.Run(); err != nil {
		return model.Errorf("command failed (%v): %s %s", err, name, strings.Join(args, " "))
	}
	return nil
}

// Capture executes and returns combined output; it never fails on a non-zero exit.
func Capture(name string, args ...string) (string, bool) {
	var buf bytes.Buffer
	cmd := exec.Command(name, args...)
	cmd.Stdout, cmd.Stderr = &buf, &buf
	err := cmd.Run()
	return strings.TrimSpace(buf.String()), err == nil
}

// RunLine runs a free-form shell command line (image.build.type=command).
func RunLine(dir, line string) error {
	fmt.Fprintf(Out, "  $ %s\n", line)
	cmd := Shell(context.Background(), dir, line)
	cmd.Stdout, cmd.Stderr = Out, Out
	if err := cmd.Run(); err != nil {
		return model.Errorf("command failed (%v): %s", err, line)
	}
	return nil
}

// Cluster is one kind cluster plus its kubectl context.
type Cluster struct{ Name string }

// Context is the kubectl context kind creates for the cluster.
func (c Cluster) Context() string { return "kind-" + c.Name }

// Exists reports whether kind knows the cluster.
func (c Cluster) Exists() bool {
	out, ok := Capture("kind", "get", "clusters")
	if !ok {
		return false
	}
	for _, l := range strings.Split(out, "\n") {
		if strings.TrimSpace(l) == c.Name {
			return true
		}
	}
	return false
}

// Create creates the cluster from a kind config file and waits for its control plane.
func (c Cluster) Create(kindConfig string) error {
	return Run("", "kind", "create", "cluster", "--name", c.Name, "--config", kindConfig, "--wait", "120s")
}

// Delete deletes the cluster and everything in it.
func (c Cluster) Delete() error { return Run("", "kind", "delete", "cluster", "--name", c.Name) }

// LoadImage copies an image from the local Docker daemon into every node of the cluster.
func (c Cluster) LoadImage(image string) error {
	return Run("", "kind", "load", "docker-image", image, "--name", c.Name)
}

// ActiveFlow is the flow deployed in the namespace ("" if none).
func (c Cluster) ActiveFlow() string {
	out, ok := Capture("kubectl", "--context", c.Context(), "get", "namespace", k8s.Namespace,
		"-o", `jsonpath={.metadata.annotations.envyard\.io/flow}`)
	if !ok {
		return ""
	}
	return out
}

// DeleteNamespace deletes the namespace of the active flow and waits until it is gone.
func (c Cluster) DeleteNamespace() error {
	return Run("", "kubectl", "--context", c.Context(), "delete", "namespace", k8s.Namespace, "--wait=true")
}

// Apply applies a manifests file.
func (c Cluster) Apply(file string) error {
	return Run("", "kubectl", "--context", c.Context(), "apply", "-f", file)
}

// ApplySecret applies a manifest with secrets, which only goes through the standard input: neither the command nor
// its output is shown.
func (c Cluster) ApplySecret(manifest []byte) error {
	cmd := exec.Command("kubectl", "--context", c.Context(), "apply", "--server-side", "--force-conflicts", "-f", "-")
	cmd.Stdin = bytes.NewReader(manifest)
	if err := cmd.Run(); err != nil {
		return model.Errorf("cannot give the registry logins to the cluster %s: kubectl apply failed (%v)", c.Name, err)
	}
	return nil
}

// WaitRollout waits until a deployment of the flow namespace is rolled out, or the timeout passes.
func (c Cluster) WaitRollout(deployment, timeout string) error {
	return Run("", "kubectl", "--context", c.Context(), "-n", k8s.Namespace,
		"rollout", "status", "deployment/"+deployment, "--timeout="+timeout)
}

// Status prints the deployments, pods and services of the flow namespace.
func (c Cluster) Status() error {
	return Run("", "kubectl", "--context", c.Context(), "-n", k8s.Namespace,
		"get", "deployments,pods,services", "-o", "wide")
}

// jib is invoked by coordinates, so the service's pom.xml does not need the plugin. It builds a tarball
// (buildTar) that is then `docker load`ed: jib:dockerBuild deadlocks on Windows when `docker info` prints
// more than the 4 KB pipe buffer Java gets (it waits for the process before reading its output).
const jib = "com.google.cloud.tools:jib-maven-plugin:3.4.4:buildTar"

// BuildImage builds a service image into the local Docker daemon.
func BuildImage(s *model.LoadedService, image string) error {
	if s.Manifest.Image == nil || s.Manifest.Image.Build == nil {
		return model.Errorf("%s: image.build is not configured; cannot build locally", s.Name)
	}
	b := s.Manifest.Image.Build
	switch b.Type {
	case "jib":
		mvn := "mvn"
		wrapper := "mvnw"
		if Windows {
			wrapper = "mvnw.cmd"
		}
		if _, err := os.Stat(filepath.Join(s.Dir, wrapper)); err == nil {
			mvn = filepath.Join(s.Dir, wrapper)
		}
		tar := filepath.Join(s.Dir, "target", "envyard-image.tar")
		if err := Run(s.Dir, mvn, "-B", "-q", "-DskipTests", "compile", jib, "-Dimage="+image,
			"-Djib.outputPaths.tar="+tar); err != nil {
			return err
		}
		return Run("", "docker", "load", "-q", "-i", tar)
	case "dockerfile":
		ctx := s.Resolve(orDefault(b.Context, "."))
		df := s.Resolve(orDefault(b.Dockerfile, "Dockerfile"))
		return Run(s.Dir, "docker", "build", "-t", image, "-f", df, ctx)
	case "command":
		return RunLine(s.Dir, strings.ReplaceAll(b.Command, "{{image}}", image))
	}
	return model.Errorf("%s: unknown build type %s", s.Name, b.Type)
}

func orDefault(v, d string) string {
	if v == "" {
		return d
	}
	return v
}
