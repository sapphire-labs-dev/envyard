package engine

import (
	"fmt"
	"io"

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

// CheckTools returns what is missing to drive a cluster (tools, a running Docker daemon). With a writer,
// it also prints every check (`envyard doctor`).
func CheckTools(w io.Writer) []string {
	say := func(format string, a ...any) {
		if w != nil {
			fmt.Fprintf(w, format, a...)
		}
	}
	var problems []string
	for _, t := range tools {
		if p, ok := execx.Which(t[0]); ok {
			say("  OK %s  %s\n", t[0], p)
		} else {
			problems = append(problems, t[0]+" not found")
			say("  x %s not found -> %s\n", t[0], t[1])
		}
	}
	if _, ok := execx.Which("docker"); ok {
		if v, ok := execx.Capture("docker", "info", "--format", "{{.ServerVersion}}"); ok {
			say("  OK docker daemon %s\n", v)
		} else {
			problems = append(problems, "docker daemon is not running")
			say("  x docker daemon is not running (start Docker Desktop)\n")
		}
	}
	return problems
}
