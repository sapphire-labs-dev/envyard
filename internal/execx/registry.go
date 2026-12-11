package execx

import (
	"fmt"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

const (
	// RegistryName is the local registry container; kind nodes reach it by this name on the "kind" network.
	RegistryName = "kind-registry"
	// RegistryPort is where the local registry listens on the host.
	RegistryPort  = 5001
	registryImage = "registry:2"
	certsDir      = "/etc/containerd/certs.d"
)

// RegistryHost is the host-side address of the local registry.
var RegistryHost = fmt.Sprintf("localhost:%d", RegistryPort)

// SplitImage splits "ghcr.io/acme/orders:pr-42" into host "ghcr.io", path "acme/orders" and tag "pr-42".
// Images without a registry host belong to docker.io.
func SplitImage(image string) (host, path, tag string) {
	tag = "latest"
	if i := strings.LastIndex(image, ":"); i > strings.LastIndex(image, "/") {
		image, tag = image[:i], image[i+1:]
	}
	first, rest, found := strings.Cut(image, "/")
	if found && (strings.ContainsAny(first, ".:") || first == "localhost") {
		return first, rest, tag
	}
	if !strings.Contains(image, "/") {
		image = "library/" + image
	}
	return "docker.io", image, tag
}

// ImageHosts are the distinct registry hosts of some images, sorted.
func ImageHosts(images []string) []string {
	var out []string
	for _, img := range images {
		if h, _, _ := SplitImage(img); !slices.Contains(out, h) {
			out = append(out, h)
		}
	}
	slices.Sort(out)
	return out
}

// LocalName is the image name in the local registry as seen from the host (for docker push).
func LocalName(image string) string {
	_, path, tag := SplitImage(image)
	return RegistryHost + "/" + path + ":" + tag
}

// EnsureRegistry starts the local registry container if it is not running.
func EnsureRegistry() error {
	state, ok := Capture("docker", "inspect", "-f", "{{.State.Running}}", RegistryName)
	switch {
	case ok && strings.TrimSpace(state) == "true":
		fmt.Fprintf(Out, "  local registry %s is running (%s)\n", RegistryName, RegistryHost)
		return nil
	case ok:
		return Run("", "docker", "start", RegistryName)
	}
	return Run("", "docker", "run", "-d", "--restart=always", "--name", RegistryName,
		"-p", fmt.Sprintf("127.0.0.1:%d:5000", RegistryPort), registryImage)
}

// RegistryRunning tells whether the local registry container is up.
func RegistryRunning() bool {
	state, ok := Capture("docker", "inspect", "-f", "{{.State.Running}}", RegistryName)
	return ok && strings.TrimSpace(state) == "true"
}

// PushLocal tags an image built in Docker with its local-registry name and pushes it.
func PushLocal(image string) error {
	local := LocalName(image)
	if err := Run("", "docker", "tag", image, local); err != nil {
		return err
	}
	return Run("", "docker", "push", "-q", local)
}

// RegistryHas tells whether the local registry has the image.
func RegistryHas(image string) bool {
	_, path, tag := SplitImage(image)
	req, _ := http.NewRequest(http.MethodHead, fmt.Sprintf("http://%s/v2/%s/manifests/%s", RegistryHost, path, tag), nil)
	req.Header.Set("Accept", strings.Join([]string{
		"application/vnd.oci.image.index.v1+json", "application/vnd.oci.image.manifest.v1+json",
		"application/vnd.docker.distribution.manifest.list.v2+json", "application/vnd.docker.distribution.manifest.v2+json",
	}, ", "))
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// UseRegistry connects the local registry to the cluster network and makes every node pull the given
// hosts through it (falling back to the real host when the registry does not have an image).
func (c Cluster) UseRegistry(hosts []string) error {
	if out, ok := Capture("docker", "network", "connect", "kind", RegistryName); !ok && !strings.Contains(out, "already exists") {
		return model.Errorf("cannot connect %s to the kind network: %s", RegistryName, out)
	}
	nodes, ok := Capture("kind", "get", "nodes", "--name", c.Name)
	if !ok {
		return model.Errorf("cannot list the nodes of %s: %s", c.Name, nodes)
	}
	mirror := fmt.Sprintf("http://%s:5000", RegistryName)
	for _, node := range strings.Fields(nodes) {
		if out, ok := Capture("docker", "exec", node, "grep", "-q", certsDir, "/etc/containerd/config.toml"); !ok {
			return model.Errorf("cluster '%s' was created without registry support (%s); "+
				"recreate it: envyard down, then up/test again", c.Name, strings.TrimSpace(out))
		}
		all := append([]string{RegistryHost}, hosts...)
		for _, h := range all {
			toml := fmt.Sprintf("[host.%q]\n  capabilities = [\"pull\", \"resolve\"]\n", mirror)
			if h != RegistryHost {
				toml = fmt.Sprintf("server = %q\n\n", "https://"+registryServer(h)) + toml
			}
			dir := certsDir + "/" + h
			cmd := exec.Command("docker", "exec", "-i", node, "sh", "-c", fmt.Sprintf("mkdir -p '%s' && cat > '%s/hosts.toml'", dir, dir))
			cmd.Stdin = strings.NewReader(toml)
			if out, err := cmd.CombinedOutput(); err != nil {
				return model.Errorf("cannot configure the mirror of %s on %s: %v: %s", h, node, err, out)
			}
		}
		fmt.Fprintf(Out, "  %s pulls %s through %s\n", node, strings.Join(hosts, ", "), RegistryName)
	}
	return nil
}

func registryServer(host string) string {
	if host == "docker.io" {
		return "registry-1.docker.io"
	}
	return host
}
