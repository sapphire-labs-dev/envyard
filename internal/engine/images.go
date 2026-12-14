package engine

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
)

// loadImages makes every image the flow needs available on the cluster; it returns the runtime image.
func (j *job) loadImages(ctx context.Context, skipBuild bool) (string, error) {
	if err := j.checkPublished(ctx); err != nil {
		return "", err
	}
	if j.runtime == "" {
		image, err := j.images().BuildRuntime(ctx, j.Version)
		if err != nil {
			return "", err
		}
		j.runtime = image
	}
	if err := j.cl.LoadImage(ctx, j.runtime); err != nil {
		return "", err
	}
	if j.built == nil {
		j.built = map[string]bool{}
	}
	for _, s := range j.p.Local() {
		if !skipBuild && !j.built[s.Image] {
			if err := j.images().Build(ctx, j.lw.MustService(s.Name), s.Image); err != nil {
				return "", err
			}
			j.built[s.Image] = true
		}
		if err := j.cl.LoadImage(ctx, s.Image); err != nil {
			return "", err
		}
	}
	if len(j.p.Local()) == 0 {
		j.say("no local builds; real services use published images")
	}
	return j.runtime, nil
}

// checkPublished fails early when the cluster would not find the published image of a real service: in the local
// registry, if there is one, or in its own.
func (j *job) checkPublished(ctx context.Context) error {
	local := j.lw.Workspace.Registry.Local
	var services []plan.Service
	for _, s := range j.p.Services {
		if s.Mode == plan.Image {
			services = append(services, s)
		}
	}
	type answer struct {
		mirrored bool
		status   execx.ImageStatus
		text     string
	}
	answers := make([]answer, len(services))
	var wg sync.WaitGroup
	for i, s := range services {
		wg.Go(func() {
			if answers[i].mirrored = local && j.images().RegistryHas(ctx, s.Image); !answers[i].mirrored {
				answers[i].status, answers[i].text = j.images().Ask(ctx, s.Image)
			}
		})
	}
	wg.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var missing, refused []string
	for i, s := range services {
		host := execx.ImageHosts([]string{s.Image})[0]
		switch a := answers[i]; {
		case a.mirrored:
			j.say("%s from the local registry", s.Image)
		case a.status == execx.ImageFound:
			j.say("%s from %s", s.Image, host)
		case a.status == execx.ImageUnknown && !local:
			j.say("warning: cannot check %s: %s", s.Image, a.text)
		case a.status == execx.ImageDenied:
			missing = append(missing, s.Name)
			if !slices.Contains(refused, host) {
				refused = append(refused, host)
			}
			j.say("no access: %s", s.Image)
		default:
			missing = append(missing, s.Name)
			j.say("missing in the registry: %s", s.Image)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	hint := ""
	if len(refused) > 0 {
		// registries answer the same when an image does not exist, not to tell which ones do
		hint = fmt.Sprintf(" %s refused access: log in (docker login %s) with a user that can read the image, and check its name and tag.",
			strings.Join(refused, " and "), refused[0])
	}
	return model.Errorf("%d image(s) not available.%s Otherwise, choose a version that is published (--tag <service>=<tag>) "+
		"or build them here (--local %s)", len(missing), hint, strings.Join(missing, ","))
}

// CatalogImages are the published image names of every service of the catalog (any tag).
func CatalogImages(lw *model.LoadedWorkspace) []string {
	var out []string
	for _, name := range lw.Names() {
		if img := lw.Services[name].Manifest.Image; img != nil && img.Repository != "" {
			out = append(out, img.Repository+":latest")
		}
	}
	return out
}
