package execx

import (
	"context"
	"os"
	goruntime "runtime"
	"strings"
)

// Daemon is what answers to the docker command: Docker or Podman.
type Daemon struct {
	Product string // "docker" or "podman"
	Version string
	Arch    string // as Go names it: amd64, arm64...
}

// FindDaemon asks the docker command who runs the containers; false: nobody answers.
func FindDaemon(ctx context.Context) (Daemon, bool) {
	// Podman has no .Server.Arch, and Docker no .Host.Arch: each one refuses the other's question
	for _, ask := range []struct{ product, command, format string }{
		{"docker", "version", "{{.Server.Version}} {{.Server.Arch}}"},
		{"podman", "info", "{{.Version.Version}} {{.Host.Arch}}"},
	} {
		out, ok := Capture(ctx, "docker", ask.command, "--format", ask.format)
		if f := strings.Fields(out); ok && len(f) == 2 && f[1] != "<nil>" {
			return Daemon{ask.product, f[0], archOf(f[1])}, true
		}
	}
	return Daemon{}, false
}

func archOf(machine string) string {
	switch machine {
	case "x86_64":
		return "amd64"
	case "aarch64", "arm64/v8":
		return "arm64"
	}
	return machine
}

// arch is the architecture of the nodes. Without an answer it is the one of this machine: it runs both, but for a
// remote daemon.
func (d Docker) arch(ctx context.Context) string {
	if found, ok := FindDaemon(ctx); ok {
		return found.Arch
	}
	say(d.Out, "  warning: docker does not say its architecture; taking the one of this machine, %s", goruntime.GOARCH)
	return goruntime.GOARCH
}

// KindProvider is what kind creates its nodes with, chosen as kind does.
func KindProvider(ctx context.Context) string {
	if p := os.Getenv("KIND_EXPERIMENTAL_PROVIDER"); p != "" {
		return p
	}
	if out, ok := Capture(ctx, "docker", "-v"); ok && strings.HasPrefix(out, "Docker version") {
		return "docker"
	}
	for _, p := range []string{"podman", "nerdctl"} {
		if _, ok := Which(p); ok {
			return p
		}
	}
	return "docker"
}
