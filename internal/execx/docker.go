package execx

import (
	"cmp"
	"context"
	"io"
	"strconv"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Docker is the Docker daemon of this machine.
type Docker struct {
	Out io.Writer // the commands that change it and what they print
}

// Build builds a service image. What it runs is shown in out, as others may be built at the same time.
func (d Docker) Build(ctx context.Context, out io.Writer, s *model.LoadedService, image string) error {
	if s.Manifest.Image == nil || s.Manifest.Image.Build == nil {
		return model.Errorf("%s: image.build is not configured; cannot build locally", s.Name)
	}
	b := s.Manifest.Image.Build
	folder := s.Resolve(cmp.Or(b.Context, "."))
	df := s.Resolve(cmp.Or(b.Dockerfile, "Dockerfile"))
	return run(ctx, out, s.Dir, "docker", "build", "-t", image, "-f", df, folder)
}

// Ports are those that an image says it has, when Docker has the image.
func (d Docker) Ports(ctx context.Context, image string) []int {
	out, ok := Capture(ctx, "docker", "image", "inspect", "-f", "{{range $p, $_ := .Config.ExposedPorts}}{{$p}} {{end}}", image)
	if !ok {
		return nil
	}
	var ports []int
	for _, p := range strings.Fields(out) {
		p, _, _ = strings.Cut(p, "/")
		if n, err := strconv.Atoi(p); err == nil {
			ports = append(ports, n)
		}
	}
	return ports
}

// ImageID is the id of an image in Docker, or "" if it is not there.
func (d Docker) ImageID(ctx context.Context, image string) string {
	id, ok := Capture(ctx, "docker", "image", "inspect", "-f", "{{.Id}}", image)
	if !ok {
		return ""
	}
	return id
}
