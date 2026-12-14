package engine

import (
	"context"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
)

// tools are the programs Envyard drives, with where to get them.
var tools = [][2]string{
	{"docker", "https://docs.docker.com/get-docker/"},
	{"kind", "winget install Kubernetes.kind  |  brew install kind  |  https://kind.sigs.k8s.io"},
	{"kubectl", "https://kubernetes.io/docs/tasks/tools/"},
}

// InstallHint says where to get a required tool.
func InstallHint(tool string) string {
	for _, t := range tools {
		if t[0] == tool {
			return t[1]
		}
	}
	return ""
}

// CheckTools returns what is missing to drive a cluster: tools, or a running Docker daemon.
func CheckTools(ctx context.Context) []string {
	var problems []string
	for _, t := range tools {
		if _, ok := execx.Which(t[0]); !ok {
			problems = append(problems, t[0]+" not found")
		}
	}
	if _, ok := execx.Which("docker"); ok {
		if _, ok := execx.Capture(ctx, "docker", "info", "--format", "{{.ServerVersion}}"); !ok {
			problems = append(problems, "docker daemon is not running")
		}
	}
	return problems
}
