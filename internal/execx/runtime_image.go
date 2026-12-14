package execx

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/embedded"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

const modulePath = "github.com/sapphire-labs-dev/envyard"

const runtimeDockerfile = "FROM gcr.io/distroless/static-debian12:nonroot\n" +
	"COPY envyard-runtime /envyard-runtime\n" +
	"ENTRYPOINT [\"/envyard-runtime\"]\n"

// BuildRuntime builds the proxy/agent image (envyard.local/runtime:<version>) with the program that comes inside a
// released binary, or else with one compiled from the Envyard source tree.
func (d Docker) BuildRuntime(ctx context.Context, version string) (string, error) {
	program, err := d.runtimeProgram(ctx, dockerArch(ctx))
	if err != nil {
		return "", err
	}
	// Tag by content: a changed runtime gets a new tag, so its pods roll; an unchanged one is built once.
	sum := sha256.Sum256(append(slices.Clone(program), runtimeDockerfile...))
	image := fmt.Sprintf("%s:%s-%x", agentapi.ImageName, version, sum[:6])
	if _, ok := Capture(ctx, "docker", "image", "inspect", image); ok {
		return image, nil
	}
	tmp, err := os.MkdirTemp("", "envyard-runtime-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	if err := os.WriteFile(filepath.Join(tmp, "Dockerfile"), []byte(runtimeDockerfile), 0o644); err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(tmp, "envyard-runtime"), program, 0o755); err != nil {
		return "", err
	}
	return image, run(ctx, d.Out, tmp, "docker", "build", "-q", "-t", image, ".")
}

// runtimeProgram is envyard-runtime for Linux on an architecture.
func (d Docker) runtimeProgram(ctx context.Context, arch string) ([]byte, error) {
	program, released, err := embedded.Runtime()
	if err != nil {
		return nil, model.Errorf("this envyard is damaged; download it again: %v", err)
	}
	if !released {
		return d.compileRuntime(ctx, arch)
	}
	if arch != goruntime.GOARCH {
		return nil, model.Errorf("this envyard is for %s and Docker runs on %s: download the one for %s", goruntime.GOARCH, arch, arch)
	}
	return program, nil
}

func (d Docker) compileRuntime(ctx context.Context, arch string) ([]byte, error) {
	root := sourceRoot()
	if root == "" {
		return nil, model.Errorf("this envyard was built from the sources and they are not here: keep it inside its checkout, or use a released one")
	}
	tmp, err := os.MkdirTemp("", "envyard-runtime-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	say(d.Out, "  building runtime (linux/%s) from %s", arch, root)
	file := filepath.Join(tmp, "envyard-runtime")
	cmd := command(ctx, "go", "build", "-trimpath", "-ldflags", "-s -w", "-o", file, "./cmd/envyard-runtime")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
	cmd.Stdout, cmd.Stderr = d.Out, d.Out
	if err := cmd.Run(); err != nil {
		return nil, model.Errorf("cannot build the runtime (is Go installed?): %v", err)
	}
	return os.ReadFile(file)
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

func dockerArch(ctx context.Context) string {
	out, ok := Capture(ctx, "docker", "info", "--format", "{{.Architecture}}")
	if ok && (strings.Contains(out, "aarch64") || strings.Contains(out, "arm64")) {
		return "arm64"
	}
	return "amd64"
}
