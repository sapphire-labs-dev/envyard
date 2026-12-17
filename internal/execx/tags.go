package execx

import (
	"context"
	"slices"
	"strings"
	"time"
)

// Tags are the versions of an image that this machine has. Envyard does not list a registry: it only pulls from it.
func (d Docker) Tags(ctx context.Context, image string) []string {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, ok := Capture(ctx, "docker", "images", "--format", "{{.Tag}}", image)
	if !ok {
		return nil
	}
	var tags []string
	for _, t := range strings.Fields(out) {
		if t != "<none>" && !slices.Contains(tags, t) {
			tags = append(tags, t)
		}
	}
	return tags
}
