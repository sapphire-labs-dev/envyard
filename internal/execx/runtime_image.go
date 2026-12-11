package execx

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/runtime"
)

const modulePath = "github.com/sapphire-labs-dev/envyard"

// BuildRuntimeImage builds the proxy/agent image (envyard.local/runtime:<version>) from the Envyard
// source tree, cross-compiling for Linux. Without the source (a released CLI) the image must already exist.
// Until images are published to a registry, Envyard is meant to be used from its source checkout.
func BuildRuntimeImage(version string) (string, error) {
	image := runtime.ImageName + ":" + version
	root := sourceRoot()
	if root == "" {
		if _, ok := Capture("docker", "image", "inspect", image); ok {
			return image, nil
		}
		return "", model.Errorf("runtime image %s not found and the Envyard source tree is not reachable "+
			"to build it (run envyard from its checkout)", image)
	}

	tmp, err := os.MkdirTemp("", "envyard-runtime-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)

	arch := dockerArch()
	fmt.Fprintf(Out, "  building runtime (linux/%s) from %s\n", arch, root)
	cmd := exec.Command("go", "build", "-trimpath", "-ldflags", "-s -w", "-o",
		filepath.Join(tmp, "envyard-runtime"), "./cmd/envyard-runtime")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
	cmd.Stdout, cmd.Stderr = Out, Out
	if err := cmd.Run(); err != nil {
		return "", model.Errorf("cannot build the runtime (is Go installed?): %v", err)
	}
	dockerfile := "FROM gcr.io/distroless/static-debian12:nonroot\n" +
		"COPY envyard-runtime /envyard-runtime\n" +
		"ENTRYPOINT [\"/envyard-runtime\"]\n"
	if err := os.WriteFile(filepath.Join(tmp, "Dockerfile"), []byte(dockerfile), 0o644); err != nil {
		return "", err
	}
	if err := Run(tmp, "docker", "build", "-q", "-t", image, "."); err != nil {
		return "", err
	}
	// Tag by content: a changed runtime gets a new tag, so its pods roll; an unchanged one keeps it.
	id, ok := Capture("docker", "image", "inspect", "-f", "{{.Id}}", image)
	id = strings.TrimPrefix(strings.TrimSpace(id), "sha256:")
	if !ok || len(id) < 12 {
		return "", model.Errorf("cannot inspect the runtime image %s", image)
	}
	tagged := runtime.ImageName + ":" + version + "-" + id[:12]
	if err := Run("", "docker", "tag", image, tagged); err != nil {
		return "", err
	}
	return tagged, nil
}

// sourceRoot finds the Envyard module root walking up from the executable and from the working directory.
func sourceRoot() string {
	var starts []string
	if exe, err := os.Executable(); err == nil {
		starts = append(starts, filepath.Dir(exe))
	}
	if wd, err := os.Getwd(); err == nil {
		starts = append(starts, wd)
	}
	for _, dir := range starts {
		for d := dir; ; d = filepath.Dir(d) {
			if isModule(filepath.Join(d, "go.mod")) {
				return d
			}
			if filepath.Dir(d) == d {
				break
			}
		}
	}
	return ""
}

func isModule(gomod string) bool {
	f, err := os.Open(gomod)
	if err != nil {
		return false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) == "module "+modulePath {
			return true
		}
	}
	return false
}

func dockerArch() string {
	out, ok := Capture("docker", "info", "--format", "{{.Architecture}}")
	if ok && (strings.Contains(out, "aarch64") || strings.Contains(out, "arm64")) {
		return "arm64"
	}
	return "amd64"
}
