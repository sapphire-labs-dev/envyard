package engine

import (
	"context"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Cluster is where the flows run: what the engine asks of kind and kubectl (execx.Cluster).
type Cluster interface {
	Lock(what string) (release func(), err error)
	Exists(ctx context.Context) (bool, error)
	Create(ctx context.Context, kindConfig string) error
	Delete(ctx context.Context) error
	UseRegistry(ctx context.Context, hosts []string) error
	LoadImage(ctx context.Context, image string) error

	Active(ctx context.Context) (flow, shape string)
	DeleteNamespace(ctx context.Context) error
	Apply(ctx context.Context, file string) error
	ApplySecret(ctx context.Context, manifest []byte) error
	WaitRollouts(ctx context.Context, deployments []string, timeout time.Duration) error
	Forward(ctx context.Context, service string, port int) (url string, stop func(), err error)
	ServiceLog(ctx context.Context, service string, lines int) string
	SaveLogs(ctx context.Context, services []string, dir string, hide func(string) string) (int, error)
}

// Docker builds and finds images (execx.Docker).
type Docker interface {
	Build(ctx context.Context, s *model.LoadedService, image string) error
	BuildRuntime(ctx context.Context, version string) (image string, err error)
	EnsureRegistry(ctx context.Context) error
	RegistryHas(ctx context.Context, image string) bool
	Ask(ctx context.Context, image string) (execx.ImageStatus, string)
	Logins(hosts []string) (map[string]execx.Login, error)
}
