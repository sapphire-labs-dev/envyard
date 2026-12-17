package engine

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/render"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
	"github.com/sapphire-labs-dev/envyard/internal/secret"
)

// DefaultTimeout is enough for most services to be ready.
const DefaultTimeout = 5 * time.Minute

// DeployOptions configures a deploy.
type DeployOptions struct {
	Timeout   time.Duration // for one more deployment to be ready
	SkipBuild bool          // reuse the local images that are in Docker
}

// deploy creates/reuses the cluster, builds and loads images, applies the flow (with recording proxies and
// the agent) and waits for every rollout. It returns the applied manifests file.
func (j *job) deploy(ctx context.Context, opt DeployOptions) (string, error) {
	var (
		runtimeImage, resources string
		objs                    []k8s.Object
		buildID                 = strconv.FormatInt(time.Now().UnixMilli(), 10)
	)
	steps := []struct {
		name string
		run  func() error
	}{
		{StageCluster, func() error { return j.alone(func() error { return j.useCluster(ctx) }) }},
		{StageImages, func() (err error) { runtimeImage, err = j.loadImages(ctx, opt); return err }},
		{StageNamespace, func() (err error) {
			objs, err = render.Render(j.lw, j.p, render.Options{Images: j.stamps(buildID), RuntimeImage: runtimeImage, NoNodePort: j.Shared != nil})
			if err != nil {
				return err
			}
			if err := j.room(ctx, render.Memory(objs)); err != nil {
				return err
			}
			return j.namespace(ctx, objs[0])
		}},
		{StageApply, func() (err error) { resources, err = j.apply(ctx, objs, buildID, opt.Timeout); return err }},
		{StageRollout, func() error { return j.rollouts(ctx, objs, opt.Timeout) }},
	}
	for i, s := range steps {
		j.stage(j.p.Flow, s.name, i+1)
		err := ended(ctx, s.run())
		j.done(j.p.Flow, s.name, err)
		if err != nil && s.name == StageCluster {
			err = clusterError{err}
		}
		if err != nil {
			return "", err
		}
	}
	return resources, nil
}

// stamps say which image each service runs, for its pod. One that is not known is taken for a new one.
func (j *job) stamps(unknown string) map[string]string {
	out := map[string]string{}
	for service, id := range j.ids {
		out[service] = cmp.Or(id, unknown)
	}
	return out
}

// clusterError is a cluster that does not come up: no flow can run.
type clusterError struct{ error }

func (c clusterError) Unwrap() error { return c.error }

// work is the folder for what Envyard writes about the flow.
func (j *job) work() (string, error) { return model.WorkDir(j.lw.Root(), j.p.Flow) }

// useCluster creates the cluster, unless it is there.
func (j *job) useCluster(ctx context.Context) error {
	reg := j.lw.Workspace.Registry.Local
	if reg {
		if err := j.images().EnsureRegistry(ctx, j.lw.Workspace.Registry.Port); err != nil {
			return err
		}
	}
	exists, err := j.cl.Exists(ctx)
	if err != nil {
		return err
	}
	if exists {
		j.say("reusing kind cluster '%s'", j.lw.Workspace.Cluster.Name)
		want, has := j.lw.Workspace.Cluster.HostPort, j.cl.HostPort(ctx, render.EntrypointNodePort)
		if want != 0 && has != 0 && want != has {
			j.say("warning: this cluster was created with the port %d, not %d (cluster.hostPort): 'envyard down' and run again to change it", has, want)
		}
	} else {
		work, err := j.work()
		if err != nil {
			return err
		}
		port, err := execx.FreePort(j.lw.Workspace.Cluster.HostPort, model.DefaultHostPort, "cluster.hostPort")
		if err != nil {
			return err
		}
		if j.Shared == nil {
			j.say("the entrypoint of the flows will be on http://localhost:%d", port)
		}
		cfg := filepath.Join(work, "kind-config.yaml")
		if err := os.WriteFile(cfg, []byte(render.KindConfig(port, reg)), 0o644); err != nil {
			return err
		}
		if err := j.cl.Create(ctx, cfg); err != nil {
			return err
		}
	}
	var here, others []string
	for _, h := range execx.ImageHosts(CatalogImages(j.lw)) {
		if execx.OnThisMachine(h) {
			here = append(here, h)
		} else {
			others = append(others, h)
		}
	}
	if len(here) > 0 {
		if err := j.cl.UseThisMachine(ctx, here); err != nil {
			return err
		}
	}
	if reg {
		return j.cl.UseRegistry(ctx, others)
	}
	return nil
}

// namespace makes room for a flow: what is there stays only if the flow is the same and is made of the same things.
func (j *job) namespace(ctx context.Context, want k8s.Object) error {
	flow, shape := j.cl.Active(ctx)
	why := replaces(flow, shape, want)
	if flow != "" && why == "" {
		_, err := j.cl.RestoreEnv(ctx) // of a run that was cut: applying does not take away what it does not know
		return err
	}
	j.fresh = true
	if err := j.forgetSeeded(); err != nil || why == "" {
		return err
	}
	j.say("%s", why)
	return j.cl.DeleteNamespace(ctx)
}

// replaces says why the active flow cannot stay, or "".
func replaces(flow, shape string, want k8s.Object) string {
	switch {
	case flow == "":
		return ""
	case flow != k8s.Annotation(want, k8s.AnnotationFlow):
		return fmt.Sprintf("flow '%s' is active; replacing it (one flow per cluster for now)", flow)
	case shape != k8s.Annotation(want, k8s.AnnotationShape):
		return fmt.Sprintf("flow '%s' has other services or infrastructure than the last time; starting it from scratch", flow)
	}
	return ""
}

func (j *job) apply(ctx context.Context, objs []k8s.Object, buildID string, timeout time.Duration) (string, error) {
	templates := render.TakeSecrets(objs, buildID)
	work, err := j.work()
	if err != nil {
		return "", err
	}
	if err := j.logins(ctx, objs[0], work); err != nil {
		return "", err
	}
	if err := j.putSecrets(ctx, objs[0], work, templates); err != nil {
		return "", err
	}
	if first := j.preparers(); len(first) > 0 {
		// before the services: one that gets there first would create its topics with the broker's defaults, and
		// would not find its buckets or schemas
		base := render.Base(objs)
		if err := j.applyTo(ctx, filepath.Join(work, "base.yaml"), base); err != nil {
			return "", err
		}
		if err := j.rollouts(ctx, base, timeout); err != nil {
			return "", err
		}
		if err := j.prepare(ctx, first); err != nil {
			return "", err
		}
	}
	resources := filepath.Join(work, "resources.yaml")
	return resources, j.applyTo(ctx, resources, objs)
}

// applyTo writes the manifests to a file, for who wants to see them, and applies it.
func (j *job) applyTo(ctx context.Context, file string, objs []k8s.Object) error {
	y, err := k8s.ToYAML(objs)
	if err != nil {
		return err
	}
	if err := os.WriteFile(file, []byte(y), 0o644); err != nil {
		return err
	}
	return j.cl.Apply(ctx, file)
}

// flowFor is what a capability has to know of the flow that runs.
func (j *job) flowFor(capability string) infra.Flow {
	f := j.p.ForInfra(j.lw, capability)
	f.Secrets = j.secrets.Fill
	f.Log = func(line string) { j.say("%s", line) }
	f.Schemas = infra.Schemas{Of: func(topic string) (*agentapi.Schema, error) { return runner.SchemaOf(j.lw, topic) }}
	// those that the flow reads or writes: where the CI registers them, services expect to find them
	f.Schemas.Topics = model.SortedKeys(j.p.Topics)
	for _, s := range f.Real {
		for _, ev := range s.Manifest.Provides.Events {
			if ev.Topic != "" && !slices.Contains(f.Schemas.Topics, ev.Topic) {
				f.Schemas.Topics = append(f.Schemas.Topics, ev.Topic)
			}
		}
	}
	return f
}

// preparers are the capabilities of a plan that have something to do before the services start, by name.
func (j *job) preparers() map[string]infra.Preparer {
	out := map[string]infra.Preparer{}
	for name := range j.p.Infra {
		if c, err := infra.In(j.lw, name); err == nil {
			if pr, ok := infra.As[infra.Preparer](c); ok {
				out[name] = pr
			}
		}
	}
	return out
}

// prepare creates what the services expect to find: topics, queues, buckets, schemas, keys...
func (j *job) prepare(ctx context.Context, first map[string]infra.Preparer) error {
	agent, stop, err := j.agent(ctx)
	if err != nil {
		return err
	}
	defer stop()
	if err := agent.Reach(infraAddresses(j.lw, j.p)); err != nil {
		return err
	}
	for _, name := range model.SortedKeys(first) {
		if err := first[name].Prepare(agent, j.flowFor(name)); err != nil {
			return err
		}
	}
	return nil
}

func (j *job) rollouts(ctx context.Context, objs []k8s.Object, timeout time.Duration) error {
	var names []string
	for _, o := range objs {
		if k8s.Kind(o) == "Deployment" {
			names = append(names, k8s.Name(o))
		}
	}
	j.say("waiting for %s", strings.Join(names, ", "))
	return j.cl.WaitRollouts(ctx, names, timeout)
}

// envSecrets are the secrets that the services and the infrastructure of a plan use.
func envSecrets(lw *model.LoadedWorkspace, p *plan.Plan) []string {
	var texts []string
	add := func(env map[string]string) { texts = slices.AppendSeq(texts, maps.Values(env)) }
	for _, s := range p.Services {
		if s.Mode.IsMock() {
			continue
		}
		m := lw.MustService(s.Name).Manifest
		add(m.Env)
		if files, err := render.ServiceFiles(lw, lw.MustService(s.Name)); err == nil { // Validate says why not
			add(files)
		}
		for _, r := range m.Requires.Infra {
			add(r.Env)
			add(r.KV)
		}
		for _, r := range m.Requires.Services {
			add(r.Env)
		}
	}
	for name := range p.Infra {
		add(lw.Workspace.Infra[name].Env)
	}
	return secret.Names(texts...)
}

// putSecrets gives the cluster the values that the environment variables refer to.
func (j *job) putSecrets(ctx context.Context, namespace k8s.Object, work string, templates map[string]string) error {
	if len(templates) == 0 {
		return nil
	}
	data := map[string]string{}
	for k, t := range templates {
		data[k] = j.secrets.Fill(t)
	}
	y, err := k8s.ToYAML(k8s.Into(k8s.Name(namespace), k8s.FlowSecretObject(data)))
	if err != nil {
		return err
	}
	if err := j.applyTo(ctx, filepath.Join(work, "namespace.yaml"), []k8s.Object{namespace}); err != nil {
		return err
	}
	return j.cl.ApplySecret(ctx, []byte(y))
}

// logins gives the cluster, which runs on this machine, the docker logins it needs to pull the published images of
// the plan: only those of their registries. Those of the images built here go too: a node that pulled the same image with
// a login asks for it again before it lets another pod use it.
func (j *job) logins(ctx context.Context, namespace k8s.Object, work string) error {
	var images []string
	for _, s := range j.p.Services {
		if s.Mode == plan.Image || s.Mode == plan.Local {
			images = append(images, s.Image)
		}
	}
	for name := range j.p.Infra {
		if image := j.lw.Workspace.Infra[name].Image; image != "" {
			images = append(images, image)
		}
	}
	if len(images) == 0 {
		return nil
	}
	logins, err := j.images().Logins(execx.ImageHosts(images))
	if err != nil {
		return err
	}
	secret, err := k8s.ToYAML(k8s.Into(k8s.Name(namespace), k8s.PullSecretObject(execx.PullConfig(logins))))
	if err != nil {
		return err
	}
	if err := j.applyTo(ctx, filepath.Join(work, "namespace.yaml"), []k8s.Object{namespace}); err != nil {
		return err
	}
	if err := j.cl.ApplySecret(ctx, []byte(secret)); err != nil {
		return err
	}
	for _, h := range model.SortedKeys(logins) {
		j.say("the cluster pulls from %s with your docker login", h)
	}
	return nil
}
