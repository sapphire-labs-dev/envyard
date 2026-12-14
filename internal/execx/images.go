package execx

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
)

// loadedFile, in the node, says which images were copied to it: "name, its id in Docker, its id in the node" per line.
// The two ids differ, so the images of the node alone do not tell whether one is the same as in Docker.
const loadedFile = "/var/lib/envyard-images"

// LoadImages copies images from the local Docker daemon into the cluster, but those that are there already.
func (c Cluster) LoadImages(ctx context.Context, images ...string) error {
	loaded, inNode := c.loaded(ctx), c.nodeImages(ctx)
	ids := map[string]string{}
	var missing []string
	for _, image := range images {
		ids[image] = (Docker{}).ImageID(ctx, image)
		if ids[image] != "" && slices.Contains(loaded, record(image, ids[image], inNode[image])) {
			say(c.Out, "  %s is in the cluster already", image)
		} else {
			missing = append(missing, image)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	args := append([]string{"load", "docker-image"}, missing...)
	if err := run(ctx, c.Out, "", "kind", append(args, "--name", c.Name)...); err != nil {
		return err
	}
	inNode = c.nodeImages(ctx)
	for _, image := range missing { // without these lines they are only copied again
		if ids[image] != "" && inNode[image] != "" {
			_, _ = Capture(ctx, "docker", "exec", c.node(), "sh", "-c", `echo "$1" >> `+loadedFile, "sh", record(image, ids[image], inNode[image]))
		}
	}
	return nil
}

func (c Cluster) node() string { return c.Name + "-control-plane" }

func record(image, id, inNode string) string { return image + " " + id + " " + inNode }

func (c Cluster) loaded(ctx context.Context) []string {
	out, ok := Capture(ctx, "docker", "exec", c.node(), "cat", loadedFile)
	if !ok {
		return nil
	}
	return strings.Split(out, "\n")
}

// nodeImages are the images in the node: name -> id. It removes those it does not need when its disk is full.
func (c Cluster) nodeImages(ctx context.Context) map[string]string {
	out, ok := Capture(ctx, "docker", "exec", c.node(), "crictl", "images", "-o", "json")
	var list struct {
		Images []struct {
			ID       string   `json:"id"`
			RepoTags []string `json:"repoTags"`
		} `json:"images"`
	}
	names := map[string]string{}
	if !ok || json.Unmarshal([]byte(out), &list) != nil {
		return names
	}
	for _, i := range list.Images {
		for _, t := range i.RepoTags {
			names[t] = i.ID
		}
	}
	return names
}
