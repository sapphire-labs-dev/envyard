package execx

import (
	"cmp"
	"context"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// jib is invoked by coordinates, so the service's pom.xml does not need the plugin. It builds a tarball
// (buildTar) that is then `docker load`ed: jib:dockerBuild deadlocks on Windows when `docker info` prints
// more than the 4 KB pipe buffer Java gets (it waits for the process before reading its output).
const jib = "com.google.cloud.tools:jib-maven-plugin:3.4.4:buildTar"

// Maven does not expect others to write in its local repository at the same time, unless it is told to lock its files.
// Versions before 3.9 ignore these.
const (
	mavenLock     = "-Daether.syncContext.named.factory=file-lock"
	mavenLockName = "-Daether.syncContext.named.nameMapper=file-gav"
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
		if err := run(ctx, out, s.Dir, mvn, "-B", "-q", "-DskipTests", mavenLock, mavenLockName, "compile", jib, "-Dimage="+image,
			"-Djib.outputPaths.tar="+tar); err != nil {
			return err
		}
		return run(ctx, out, "", "docker", "load", "-q", "-i", tar)
	case "dockerfile":
		folder := s.Resolve(cmp.Or(b.Context, "."))
		df := s.Resolve(cmp.Or(b.Dockerfile, "Dockerfile"))
		return run(ctx, out, s.Dir, "docker", "build", "-t", image, "-f", df, folder)
	case "command":
		return runLine(ctx, out, s.Dir, strings.ReplaceAll(b.Command, "{{image}}", image))
	}
	return model.Errorf("%s: unknown build type %s", s.Name, b.Type)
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
