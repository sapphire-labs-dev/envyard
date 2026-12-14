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

// LoadImage copies an image from the local Docker daemon into the cluster, unless it is there already.
func (c Cluster) LoadImage(ctx context.Context, image string) error {
	id, ok := Capture(ctx, "docker", "image", "inspect", "-f", "{{.Id}}", image)
	if ok && slices.Contains(c.loaded(ctx), record(image, id, c.nodeImages(ctx)[image])) {
		say(c.Out, "  %s is in the cluster already", image)
		return nil
	}
	if err := run(ctx, c.Out, "", "kind", "load", "docker-image", image, "--name", c.Name); err != nil {
		return err
	}
	if inNode := c.nodeImages(ctx)[image]; ok && inNode != "" { // without this line it is only copied again
		_, _ = Capture(ctx, "docker", "exec", c.node(), "sh", "-c", `echo "$1" >> `+loadedFile, "sh", record(image, id, inNode))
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
