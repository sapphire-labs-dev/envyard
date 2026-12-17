package engine

import (
	"context"
	"io"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Cluster is where the flows run: what the engine asks of kind and kubectl (execx.Cluster).
type Cluster interface {
	Lock(ctx context.Context, what string, waiting func(why string)) (release func(), err error)
	Exists(ctx context.Context) (bool, error)
	Create(ctx context.Context, kindConfig string) error
	Delete(ctx context.Context) error
	HostPort(ctx context.Context, nodePort int) int
	UseRegistry(ctx context.Context, hosts []string) error
	UseThisMachine(ctx context.Context, hosts []string) error
	LoadImages(ctx context.Context, images ...string) error

	Active(ctx context.Context) (flow, shape string)
	DeleteNamespace(ctx context.Context) error
	Apply(ctx context.Context, file string) error
	ApplySecret(ctx context.Context, manifest []byte) error
	WaitRollouts(ctx context.Context, deployments []string, timeout time.Duration) error
	Forward(ctx context.Context, service string, port int) (url string, stop func(), err error)
	// Restart replaces the pod of a service, with some environment variables changed until RestoreEnv.
	Restart(ctx context.Context, deployment string, env map[string]*string) error
	RestoreEnv(ctx context.Context) ([]string, error)
	ServiceLog(ctx context.Context, service string, lines int) string
	// LogSince is what a service wrote since a moment, each line with its time.
	LogSince(ctx context.Context, service string, since time.Time) string
	// Digests are the images that the pods of the services run, by service.
	Digests(ctx context.Context) (map[string]string, error)
	SaveLogs(ctx context.Context, services []string, dir string, hide func(string) string) (int, error)
}

// Docker builds and finds images (execx.Docker).
type Docker interface {
	Build(ctx context.Context, out io.Writer, s *model.LoadedService, image string) error
	BuildRuntime(ctx context.Context, version string) (image string, err error)
	ImageID(ctx context.Context, image string) string
	EnsureRegistry(ctx context.Context, port int) error
	RegistryHas(ctx context.Context, image string) (digest string, ok bool)
	// Ask says whether an image is in its registry: with its digest if it is, or else with why not.
	Ask(ctx context.Context, image string) (status execx.ImageStatus, text string)
	Logins(hosts []string) (map[string]execx.Login, error)
}
