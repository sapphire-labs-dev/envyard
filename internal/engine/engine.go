// Package engine runs Envyard's operations (deploy a flow, test, publish) for every front end: the CLI
// prints what happens, `envyard ui` streams it to the browser. Both see the same stages and results.
package engine

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/render"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
	"github.com/sapphire-labs-dev/envyard/internal/secret"
)

// Stages of bringing a flow up, then running it. The UI draws them as a pipeline.
const (
	StageCluster   = "cluster"
	StageImages    = "images"
	StageNamespace = "namespace"
	StageApply     = "apply"
	StageRollout   = "rollout"
	StageRun       = "run"
)

// Stages in order; StageRun is only part of `test`.
var Stages = []string{StageCluster, StageImages, StageNamespace, StageApply, StageRollout, StageRun}

// Event is a live update: a stage of a flow started or ended, or a scenario/line changed status.
type Event struct {
	Type     string           `json:"type"` // "plan", "stage", "progress"
	Flow     string           `json:"flow"`
	Stage    string           `json:"stage,omitempty"`
	Status   runner.Status    `json:"status,omitempty"`
	Msg      string           `json:"msg,omitempty"`
	Plan     *PlanView        `json:"plan,omitempty"`
	Progress *runner.Progress `json:"progress,omitempty"`
}

// PlanView is a plan as the UI shows it.
type PlanView struct {
	Flow       string            `json:"flow"`
	Entrypoint string            `json:"entrypoint"`
	Services   map[string]string `json:"services"` // name -> mode
	Skipped    []string          `json:"skipped"`
	Infra      []string          `json:"infra"`
	Warnings   []string          `json:"warnings"`
}

// ViewOf summarizes a plan.
func ViewOf(p *plan.Plan) *PlanView {
	v := &PlanView{Flow: p.Flow, Entrypoint: p.Entrypoint, Services: map[string]string{}, Skipped: p.Skipped,
		Infra: model.SortedKeys(p.Infra), Warnings: p.Warnings}
	for _, s := range p.Services {
		v.Services[s.Name] = s.Mode.String()
	}
	return v
}

// Engine runs operations. Out receives the log (commands and their output); OnEvent, the live updates.
type Engine struct {
	Version string
	Out     io.Writer
	OnEvent func(Event)
	OnPlan  func(*model.LoadedWorkspace, *plan.Plan) // the CLI prints the plan before deploying
	What    string                                   // what runs, for who finds the cluster in use

	secrets secret.Values  // those of the flow that runs
	hiding  *secret.Writer // Out without them

	runtime string          // image of the proxies and the agent, once built
	built   map[string]bool // local images built in this run: `test` deploys flow after flow and must not rebuild
}

func (e *Engine) out() io.Writer {
	if e.hiding == nil {
		to := e.Out
		if to == nil {
			to = os.Stdout
		}
		e.hiding = &secret.Writer{To: to, Values: func() secret.Values { return e.secrets }}
	}
	return e.hiding
}

// hide keeps the secrets out of an error, which may have the log of a service.
func (e *Engine) hide(err error) error {
	if err == nil || e.secrets.Hide(err.Error()) == err.Error() {
		return err
	}
	return model.Errorf("%s", e.secrets.Hide(err.Error()))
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
func (e *Engine) putSecrets(cl execx.Cluster, namespace k8s.Object, work string, templates map[string]string) error {
	if len(templates) == 0 {
		return nil
	}
	data := map[string]string{}
	for k, t := range templates {
		data[k] = e.secrets.Fill(t)
	}
	y, err := k8s.ToYAML([]k8s.Object{k8s.FlowSecretObject(data)})
	if err != nil {
		return err
	}
	if err := applyTo(cl, filepath.Join(work, "namespace.yaml"), []k8s.Object{namespace}); err != nil {
		return err
	}
	return cl.ApplySecret([]byte(y))
}

func (e *Engine) emit(ev Event) {
	if e.OnEvent != nil {
		e.OnEvent(ev)
	}
}

// stage prints the CLI header and tells the UI that the stage started.
func (e *Engine) stage(flow, name string, n int) {
	fmt.Fprintf(e.out(), "\n==> %d/5 %s\n", n, name)
	e.emit(Event{Type: "stage", Flow: flow, Stage: name, Status: runner.Running})
}

func (e *Engine) done(flow, name string, err error) {
	ev := Event{Type: "stage", Flow: flow, Stage: name, Status: runner.Passed}
	if err != nil {
		ev.Status, ev.Msg = runner.Failed, e.secrets.Hide(err.Error())
	}
	e.emit(ev)
}

// PlanFor slices the workspace for one flow.
func PlanFor(lw *model.LoadedWorkspace, fl *flowyard.Flow, opt plan.Options) (*plan.Plan, error) {
	return plan.Make(lw, plan.Source{
		Flow: fl.Name, Origin: fl.Origin(), Participants: fl.Participants(),
		Topics: fl.Topics(model.Kafka), Buckets: fl.Buckets(), Sent: fl.Sent(model.Kafka),
		Queues: fl.Topics(model.SQS), SentQueues: fl.Sent(model.SQS), RabbitMQ: len(fl.Topics(model.RabbitMQ)) > 0,
		MockedOn: fl.MockedOn(), MockedTo: fl.MockedTo(), Entrypoint: fl.Entrypoint(), Observed: fl.Observed(),
	}, opt)
}

// deploy creates/reuses the cluster, builds and loads images, applies the flow (with recording proxies and
// the agent) and waits for every rollout. It returns the cluster and the applied manifests file.
func (e *Engine) deploy(lw *model.LoadedWorkspace, p *plan.Plan, skipBuild bool, timeout string) (execx.Cluster, string, error) {
	cl := execx.Cluster{Name: lw.Workspace.Cluster.Name}
	var (
		runtimeImage, resources string
		objs                    []k8s.Object
		buildID                 = strconv.FormatInt(time.Now().UnixMilli(), 10)
	)
	steps := []struct {
		name string
		run  func() error
	}{
		{StageCluster, func() error { return e.cluster(lw, cl, p.Flow) }},
		{StageImages, func() (err error) { runtimeImage, err = e.images(lw, cl, p, skipBuild); return err }},
		{StageNamespace, func() (err error) {
			objs, err = render.Render(lw, p, render.Options{BuildID: buildID, RuntimeImage: runtimeImage})
			if err != nil {
				return err
			}
			return e.namespace(cl, objs[0])
		}},
		{StageApply, func() (err error) { resources, err = e.apply(lw, cl, p, objs, buildID, timeout); return err }},
		{StageRollout, func() error { return e.rollouts(cl, objs, timeout) }},
	}
	for i, s := range steps {
		e.stage(p.Flow, s.name, i+1)
		err := s.run()
		e.done(p.Flow, s.name, err)
		if err != nil && s.name == StageCluster {
			err = clusterError{err}
		}
		if err != nil {
			return cl, "", err
		}
	}
	return cl, resources, nil
}

// lock takes the cluster of a workspace: two runs at once would delete each other's services.
func (e *Engine) lock(lw *model.LoadedWorkspace) (func(), error) {
	what := e.What
	if what == "" {
		what = "envyard"
	}
	return execx.Cluster{Name: lw.Workspace.Cluster.Name}.Lock(what)
}

// Up deploys a flow and leaves it there. It returns the cluster and the applied manifests file.
func (e *Engine) Up(lw *model.LoadedWorkspace, p *plan.Plan, skipBuild bool, timeout string) (execx.Cluster, string, error) {
	release, err := e.lock(lw)
	if err != nil {
		return execx.Cluster{}, "", err
	}
	defer release()
	if e.secrets, err = secret.Read(envSecrets(lw, p)); err != nil {
		return execx.Cluster{}, "", err
	}
	cl, file, err := e.deploy(lw, p, skipBuild, timeout)
	return cl, file, e.hide(err)
}

// Down deletes the cluster of a workspace; false: there was none.
func (e *Engine) Down(lw *model.LoadedWorkspace) (bool, error) {
	release, err := e.lock(lw)
	if err != nil {
		return false, err
	}
	defer release()
	cl := execx.Cluster{Name: lw.Workspace.Cluster.Name}
	if exists, err := cl.Exists(); err != nil || !exists {
		return false, err
	}
	return true, cl.Delete()
}

func (e *Engine) work(lw *model.LoadedWorkspace, flow string) (string, error) {
	return model.WorkDir(lw.Root(), flow)
}

func (e *Engine) cluster(lw *model.LoadedWorkspace, cl execx.Cluster, flow string) error {
	reg := lw.Workspace.Registry.Local
	if reg {
		if err := execx.EnsureRegistry(); err != nil {
			return err
		}
	}
	exists, err := cl.Exists()
	if err != nil {
		return err
	}
	if exists {
		fmt.Fprintf(e.out(), "  reusing kind cluster '%s'\n", cl.Name)
	} else {
		work, err := e.work(lw, flow)
		if err != nil {
			return err
		}
		cfg := filepath.Join(work, "kind-config.yaml")
		if err := os.WriteFile(cfg, []byte(render.KindConfig(lw.Workspace.Cluster.HostPort, reg)), 0o644); err != nil {
			return err
		}
		if err := cl.Create(cfg); err != nil {
			return err
		}
	}
	if reg {
		return cl.UseRegistry(execx.ImageHosts(CatalogImages(lw)))
	}
	return nil
}

// images makes every image the flow needs available on the cluster; it returns the runtime image.
func (e *Engine) images(lw *model.LoadedWorkspace, cl execx.Cluster, p *plan.Plan, skipBuild bool) (string, error) {
	if err := e.checkPublished(p, lw.Workspace.Registry.Local); err != nil {
		return "", err
	}
	if e.runtime == "" {
		image, err := execx.BuildRuntimeImage(e.Version)
		if err != nil {
			return "", err
		}
		e.runtime = image
	}
	runtimeImage := e.runtime
	if err := cl.LoadImage(runtimeImage); err != nil {
		return "", err
	}
	if e.built == nil {
		e.built = map[string]bool{}
	}
	for _, s := range p.Local() {
		if !skipBuild && !e.built[s.Image] {
			if err := execx.BuildImage(lw.MustService(s.Name), s.Image); err != nil {
				return "", err
			}
			e.built[s.Image] = true
		}
		if err := cl.LoadImage(s.Image); err != nil {
			return "", err
		}
	}
	if len(p.Local()) == 0 {
		fmt.Fprintln(e.out(), "  no local builds; real services use published images")
	}
	return runtimeImage, nil
}

// namespace makes room for a flow: what is there stays only if the flow is the same and is made of the same things.
func (e *Engine) namespace(cl execx.Cluster, want k8s.Object) error {
	flow, shape := cl.Active()
	why := replaces(flow, shape, want)
	if why == "" {
		return nil
	}
	fmt.Fprintf(e.out(), "  %s\n", why)
	return cl.DeleteNamespace()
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

func (e *Engine) apply(lw *model.LoadedWorkspace, cl execx.Cluster, p *plan.Plan, objs []k8s.Object, buildID, timeout string) (string, error) {
	templates := render.TakeSecrets(objs, buildID)
	work, err := e.work(lw, p.Flow)
	if err != nil {
		return "", err
	}
	if err := e.logins(lw, cl, p, objs[0], work); err != nil {
		return "", err
	}
	if err := e.putSecrets(cl, objs[0], work, templates); err != nil {
		return "", err
	}
	needs := func(cap string) bool { _, ok := p.Infra[cap]; return ok }
	first := append([]string{"s3", model.Kafka, model.RabbitMQ, model.SQS, model.Consul, "cratedb"}, model.SortedKeys(lw.Workspace.Infra)...)
	if slices.ContainsFunc(first, needs) {
		// before the services: one that gets there first would create its topics with the broker's defaults, and
		// would not find its buckets or schemas
		base := render.Base(objs)
		if err := applyTo(cl, filepath.Join(work, "base.yaml"), base); err != nil {
			return "", err
		}
		if err := e.rollouts(cl, base, timeout); err != nil {
			return "", err
		}
		if err := e.prepare(lw, cl, p); err != nil {
			return "", err
		}
	}
	resources := filepath.Join(work, "resources.yaml")
	return resources, applyTo(cl, resources, objs)
}

func applyTo(cl execx.Cluster, file string, objs []k8s.Object) error {
	y, err := k8s.ToYAML(objs)
	if err != nil {
		return err
	}
	if err := os.WriteFile(file, []byte(y), 0o644); err != nil {
		return err
	}
	return cl.Apply(file)
}

// schemas registers the contracts of the topics that the flow reads or writes: where the CI does that, services expect
// to find them. One that the registry refuses is only a warning: the flow may not use it.
func (e *Engine) schemas(lw *model.LoadedWorkspace, agent *runner.AgentClient, p *plan.Plan) {
	topics := model.SortedKeys(p.Topics)
	for _, s := range p.Services {
		if s.Mode != plan.Local && s.Mode != plan.Image {
			continue
		}
		for _, ev := range lw.MustService(s.Name).Manifest.Provides.Events {
			if !slices.Contains(topics, ev.Topic) {
				topics = append(topics, ev.Topic)
			}
		}
	}
	for _, t := range topics {
		schema, err := runner.SchemaOf(lw, t)
		if err == nil && (schema == nil || schema.Raw) {
			continue // its messages are JSON, or have no registry
		}
		if err == nil {
			err = agent.RegisterSchema(t, *schema)
		}
		if err != nil {
			fmt.Fprintf(e.out(), "  warning: the schema of %s was not registered: %v\n", t, err)
			continue
		}
		fmt.Fprintf(e.out(), "  schema %s-value\n", t)
	}
}

// definitions creates the exchanges, queues and bindings of the definitions files of the real services.
func (e *Engine) definitions(lw *model.LoadedWorkspace, agent *runner.AgentClient, p *plan.Plan) error {
	for _, s := range p.Services {
		svc := lw.MustService(s.Name)
		file := svc.Manifest.Requires.Infra[model.RabbitMQ].Definitions
		if s.Mode.IsMock() || file == "" {
			continue
		}
		b, err := os.ReadFile(svc.Resolve(file))
		if err != nil {
			return err
		}
		d, err := agentapi.ParseDefinitions(b)
		if err == nil {
			err = agent.CreateDefinitions(*d)
		}
		if err != nil {
			return model.Errorf("%s: %s: %v", s.Name, file, err)
		}
		fmt.Fprintf(e.out(), "  rabbitmq: %d exchange(s), %d queue(s) and %d binding(s) of %s\n",
			len(d.Exchanges), len(d.Queues), len(d.Bindings), s.Name)
	}
	return nil
}

// scripts runs the .sql files of the real services in CrateDB.
func (e *Engine) scripts(lw *model.LoadedWorkspace, agent *runner.AgentClient, p *plan.Plan) error {
	for _, s := range p.Services {
		svc := lw.MustService(s.Name)
		req := svc.Manifest.Requires.Infra["cratedb"]
		if s.Mode.IsMock() || len(req.Scripts) == 0 {
			continue
		}
		db, name, _ := infra.DatabaseOf(svc, infra.Crate)
		for _, f := range req.Scripts {
			b, err := os.ReadFile(svc.Resolve(f))
			if err == nil {
				_, err = agent.SQL(agentapi.SQLRequest{URL: db.URL(s.Name, name), SQL: string(b), Script: true})
			}
			if err != nil {
				return model.Errorf("%s: %s: %v", s.Name, f, err)
			}
			fmt.Fprintf(e.out(), "  cratedb: %s of %s\n", f, s.Name)
		}
	}
	return nil
}

// consulKV are the keys that the real services ask for (Validate makes sure they agree).
func (e *Engine) consulKV(lw *model.LoadedWorkspace, p *plan.Plan) (map[string][]byte, error) {
	out := map[string][]byte{}
	for _, s := range p.Services {
		if s.Mode.IsMock() {
			continue
		}
		kv, err := load.ConsulKV(lw.MustService(s.Name))
		if err != nil {
			return nil, err
		}
		for k, v := range kv {
			out[k] = []byte(e.secrets.Fill(string(v)))
		}
	}
	return out, nil
}

// prepare creates the topics, queues and buckets, and registers the schemas.
func (e *Engine) prepare(lw *model.LoadedWorkspace, cl execx.Cluster, p *plan.Plan) error {
	base, stop, err := runner.PortForward(cl.Context())
	if err != nil {
		return err
	}
	defer stop()
	agent := runner.NewAgentClient(base)
	if err := agent.Reach(infraAddresses(lw, p)); err != nil {
		return err
	}
	if buckets := p.Infra["s3"]; len(buckets) > 0 {
		if err := agent.CreateBuckets(buckets); err != nil {
			return err
		}
		for _, b := range buckets {
			fmt.Fprintf(e.out(), "  bucket %s\n", b)
		}
	}
	if queues := p.Infra[model.SQS]; len(queues) > 0 {
		if err := agent.CreateQueues(queues); err != nil {
			return err
		}
		for _, q := range queues {
			fmt.Fprintf(e.out(), "  queue %s\n", q)
		}
	}
	if err := e.definitions(lw, agent, p); err != nil {
		return err
	}
	if err := e.scripts(lw, agent, p); err != nil {
		return err
	}
	if _, ok := p.Infra[model.Consul]; ok {
		kv, err := e.consulKV(lw, p)
		if err == nil {
			err = agent.SetUpConsul(agentapi.ConsulRequest{KV: kv})
		}
		if err != nil {
			return err
		}
		fmt.Fprintf(e.out(), "  consul: %d key(s)\n", len(kv))
	}
	if _, ok := p.Infra[model.Kafka]; !ok {
		return nil
	}
	e.schemas(lw, agent, p)
	if len(p.Topics) == 0 {
		return nil
	}
	warnings, err := agent.CreateTopics(p.Topics)
	if err != nil {
		return err
	}
	for _, t := range model.SortedKeys(p.Topics) {
		fmt.Fprintf(e.out(), "  topic %s (%d partition(s))\n", t, p.Topics[t])
	}
	for _, w := range warnings {
		fmt.Fprintln(e.out(), "  warning:", w)
	}
	return nil
}

// consumersTimeout covers the session timeout of the usual Kafka clients (45s) plus the rebalances after it: that
// is how long a partition may stay with a pod that stopped without leaving its group.
const consumersTimeout = 2 * time.Minute

func notName(r rune) bool { return r == ' ' || r == ',' || r == ':' }

// consumers waits until the services read the topics they declare. It only warns: a service may read without
// a consumer group, which Kafka does not show.
func (e *Engine) consumers(cl execx.Cluster, agent *runner.AgentClient, p *plan.Plan) error {
	if len(p.Consumers) == 0 {
		return nil
	}
	want := map[string][]agentapi.Consumer{}
	for _, c := range p.Consumers {
		want[c.From.Broker] = append(want[c.From.Broker], agentapi.Consumer{Service: c.Service, Topic: c.From.Name})
	}
	fmt.Fprintln(e.out(), "  waiting for the consumers")
	start := time.Now()
	pending := func() ([]string, error) {
		var out []string
		for _, broker := range model.SortedKeys(want) {
			p, err := agent.PendingConsumers(broker, want[broker])
			if err != nil {
				return nil, err
			}
			out = append(out, p...)
		}
		return out, nil
	}
	left, err := runner.WaitConsumers(pending,
		consumersTimeout, 500*time.Millisecond)
	if err != nil {
		return err
	}
	if len(left) == 0 {
		fmt.Fprintf(e.out(), "  consumers ready after %.1fs\n", time.Since(start).Seconds())
	}
	for _, l := range left {
		fmt.Fprintf(e.out(), "  warning: after %s, %s; the scenarios may lose messages\n", consumersTimeout, l)
	}
	for _, s := range p.Services { // why they do not read is usually there
		if !slices.ContainsFunc(left, func(l string) bool { return slices.Contains(strings.FieldsFunc(l, notName), s.Name) }) {
			continue
		}
		if log := cl.ServiceLog(s.Name, 15); log != "" {
			fmt.Fprintf(e.out(), "  --- end of the log of %s ---\n%s\n", s.Name, log)
		}
	}
	return nil
}

func (e *Engine) rollouts(cl execx.Cluster, objs []k8s.Object, timeout string) error {
	limit, err := time.ParseDuration(timeout)
	if err != nil {
		return model.Errorf("--timeout: %v", err)
	}
	var names []string
	for _, o := range objs {
		if k8s.Kind(o) == "Deployment" {
			names = append(names, k8s.Name(o))
		}
	}
	fmt.Fprintf(e.out(), "  waiting for %s\n", strings.Join(names, ", "))
	return cl.WaitRollouts(names, limit)
}

// checkPublished fails early when the cluster would not find the published image of a real service: in the local
// registry, if there is one, or in its own.
func (e *Engine) checkPublished(p *plan.Plan, local bool) error {
	var services []plan.Service
	for _, s := range p.Services {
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
			if answers[i].mirrored = local && execx.RegistryHas(s.Image); !answers[i].mirrored {
				answers[i].status, answers[i].text = execx.AskRegistry(s.Image)
			}
		})
	}
	wg.Wait()

	var missing, refused []string
	for i, s := range services {
		host := execx.ImageHosts([]string{s.Image})[0]
		switch a := answers[i]; {
		case a.mirrored:
			fmt.Fprintf(e.out(), "  %s from the local registry\n", s.Image)
		case a.status == execx.ImageFound:
			fmt.Fprintf(e.out(), "  %s from %s\n", s.Image, host)
		case a.status == execx.ImageUnknown && !local:
			fmt.Fprintf(e.out(), "  warning: cannot check %s: %s\n", s.Image, a.text)
		case a.status == execx.ImageDenied:
			missing = append(missing, s.Name)
			if !slices.Contains(refused, host) {
				refused = append(refused, host)
			}
			fmt.Fprintf(e.out(), "  no access: %s\n", s.Image)
		default:
			missing = append(missing, s.Name)
			fmt.Fprintf(e.out(), "  missing in the registry: %s\n", s.Image)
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

// logins gives the cluster, which runs on this machine, the docker logins it needs to pull the published images of
// the plan: only those of their registries.
func (e *Engine) logins(lw *model.LoadedWorkspace, cl execx.Cluster, p *plan.Plan, namespace k8s.Object, work string) error {
	var images []string
	for _, s := range p.Services {
		if s.Mode == plan.Image {
			images = append(images, s.Image)
		}
	}
	for name := range p.Infra {
		if image := lw.Workspace.Infra[name].Image; image != "" {
			images = append(images, image)
		}
	}
	if len(images) == 0 {
		return nil
	}
	logins, err := execx.DockerLogins(execx.ImageHosts(images))
	if err != nil {
		return err
	}
	secret, err := k8s.ToYAML([]k8s.Object{k8s.PullSecretObject(execx.PullConfig(logins))})
	if err != nil {
		return err
	}
	if err := applyTo(cl, filepath.Join(work, "namespace.yaml"), []k8s.Object{namespace}); err != nil {
		return err
	}
	if err := cl.ApplySecret([]byte(secret)); err != nil {
		return err
	}
	for _, h := range model.SortedKeys(logins) {
		fmt.Fprintf(e.out(), "  the cluster pulls from %s with your docker login\n", h)
	}
	return nil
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

// TestOptions configures `test`.
type TestOptions struct {
	Plan       plan.Options
	Timeout    string // rollout timeout per deployment
	SkipBuild  bool
	SkipDeploy bool
	Reset      bool // reset before every scenario
}

// Test deploys each flow and runs its scenarios, one flow at a time. A flow that cannot be planned, deployed or
// reached counts as failed (all its scenarios) and the next one runs; only a cluster that does not come up stops
// everything. Modes (flow -> service -> mode) feed the reports.
func (e *Engine) Test(lw *model.LoadedWorkspace, cat *flowyard.Catalog, flows []string, opt TestOptions) (runner.Result, map[string]map[string]string, error) {
	total := runner.Result{}
	modes := map[string]map[string]string{}
	release, err := e.lock(lw)
	if err != nil {
		return total, modes, err
	}
	defer release()
	for _, name := range flows {
		fl, known := cat.Flows[name]
		if !known {
			_, err := cat.Get(name)
			return total, modes, err
		}
		res, err := e.testFlow(lw, cat, name, opt, modes)
		var down clusterError
		if !errors.As(err, &down) {
			err = e.hide(err)
		}
		if err != nil {
			fmt.Fprintf(e.out(), "\nerror: flow '%s' did not run: %v\n", name, err)
			res = e.notRun(fl, err)
		}
		total.Add(res)
		e.hiding.Flush()
		if errors.As(err, &down) {
			return total, modes, err
		}
	}
	return total, modes, nil
}

// clusterError is a cluster that does not come up: no flow can run.
type clusterError struct{ error }

func (c clusterError) Unwrap() error { return c.error }

func (e *Engine) testFlow(lw *model.LoadedWorkspace, cat *flowyard.Catalog, name string, opt TestOptions,
	modes map[string]map[string]string) (runner.Result, error) {
	fl, err := cat.Get(name) // refuses flows with errors
	if err != nil {
		return runner.Result{}, err
	}
	p, err := PlanFor(lw, fl, opt.Plan)
	if err != nil {
		return runner.Result{}, err
	}
	if e.OnPlan != nil {
		e.OnPlan(lw, p)
	}
	e.emit(Event{Type: "plan", Flow: fl.Name, Plan: ViewOf(p)})
	modes[fl.Name] = map[string]string{}
	for _, s := range p.Services {
		modes[fl.Name][s.Name] = strings.Replace(s.Mode.String(), " (OpenAPI)", "", 1)
	}
	if e.secrets, err = secret.Read(fl.Secrets()); err != nil {
		return runner.Result{}, err
	}
	env, err := secret.Read(envSecrets(lw, p))
	if err != nil && !opt.SkipDeploy { // without a deploy they are only there to be hidden
		return runner.Result{}, err
	}
	maps.Copy(e.secrets, env)
	if !opt.SkipDeploy {
		if cl, _, err := e.deploy(lw, p, opt.SkipBuild, opt.Timeout); err != nil {
			if cl.ActiveFlow() == p.Flow {
				e.saveLogs(lw, cl, p)
			}
			return runner.Result{}, err
		}
	}
	return e.run(lw, fl, p, opt.Reset)
}

// notRun is the result of a flow whose scenarios could not run: all of them failed, for the same reason.
func (e *Engine) notRun(fl *flowyard.Flow, err error) runner.Result {
	var res runner.Result
	add := func(file, name string, line int) {
		msg := "the flow did not run: " + err.Error()
		res.Failed++
		res.Cases = append(res.Cases, runner.Case{Flow: fl.Name, File: file, Name: name, Line: line, Failures: []string{msg}})
		e.emit(Event{Type: "progress", Flow: fl.Name, Progress: &runner.Progress{Flow: fl.Name, File: file, Scenario: name,
			Role: "scenario", Status: runner.Failed, Msg: msg}})
	}
	for _, f := range fl.Files {
		for _, s := range f.Scenarios {
			add(f.Path, s.Name, s.Line)
		}
	}
	if len(res.Cases) == 0 { // a file with errors may have none, but it did not pass
		add("", "(no scenario)", 0)
	}
	return res
}

func (e *Engine) run(lw *model.LoadedWorkspace, fl *flowyard.Flow, p *plan.Plan, reset bool) (runner.Result, error) {
	fmt.Fprintf(e.out(), "\n==> running flow '%s'\n", fl.Name)
	e.emit(Event{Type: "stage", Flow: fl.Name, Stage: StageRun, Status: runner.Running})
	cl := execx.Cluster{Name: lw.Workspace.Cluster.Name}
	base, stop, err := runner.PortForward(cl.Context())
	if err != nil {
		e.done(fl.Name, StageRun, err)
		return runner.Result{}, err
	}
	defer stop()
	agent := runner.NewAgentClient(base)
	if err := agent.Reach(addresses(lw, p)); err != nil {
		e.done(fl.Name, StageRun, err)
		return runner.Result{}, err
	}
	if err := e.consumers(cl, agent, p); err != nil {
		e.done(fl.Name, StageRun, err)
		return runner.Result{}, err
	}
	var recorded, workers []string
	for _, s := range p.Services {
		if lw.MustService(s.Name).Manifest.Worker {
			workers = append(workers, s.Name)
		} else {
			recorded = append(recorded, s.Name) // every other service, real or mock, is behind a proxy
		}
	}
	var brokers []string
	for _, b := range []string{model.RabbitMQ, model.SQS} {
		if _, ok := p.Infra[b]; ok {
			brokers = append(brokers, b)
		}
	}
	clean := ResetFor(p)
	if _, ok := p.Infra[model.Consul]; ok {
		kv, err := e.consulKV(lw, p)
		if err != nil {
			e.done(fl.Name, StageRun, err)
			return runner.Result{}, err
		}
		clean.Consul = &agentapi.ConsulRequest{KV: kv}
	}
	r := &runner.Runner{Brokers: brokers, LW: lw, Agent: agent, Out: e.out(),
		Recorded: recorded, Workers: workers, ResetAll: reset, Reset: clean,
		Progress: func(pr runner.Progress) {
			pr.Msg = e.secrets.Hide(pr.Msg)
			e.emit(Event{Type: "progress", Flow: fl.Name, Progress: &pr})
		}}
	res := r.RunFlow(fl.WithSecrets(e.secrets))
	for i := range res.Cases {
		res.Cases[i].Hide(e.secrets.Hide)
	}
	var failed error
	if res.Failed > 0 {
		failed = fmt.Errorf("%d scenario(s) failed", res.Failed)
		e.saveLogs(lw, cl, p)
	}
	e.done(fl.Name, StageRun, failed)
	return res, nil
}

// addresses are the host:port of what a flow has in the cluster: the services, their proxies and the infrastructure.
func addresses(lw *model.LoadedWorkspace, p *plan.Plan) []string {
	var out []string
	for _, s := range p.Services {
		if m := lw.MustService(s.Name).Manifest; !m.Worker {
			out = append(out, fmt.Sprintf("%s:%d", s.Name, m.Port), fmt.Sprintf("%s-real:%d", s.Name, m.Port),
				fmt.Sprintf("%s:%d", s.Name, agentapi.AdminPort))
		}
	}
	return append(out, infraAddresses(lw, p)...)
}

func infraAddresses(lw *model.LoadedWorkspace, p *plan.Plan) []string {
	var out []string
	for _, name := range model.SortedKeys(p.Infra) {
		if c, err := infra.In(lw, name); err == nil {
			o := c.Outputs("", "")
			out = append(out, o["host"]+":"+o["port"])
		}
	}
	return out
}

// saveLogs keeps the logs of the real services: the next flow deletes their pods.
func (e *Engine) saveLogs(lw *model.LoadedWorkspace, cl execx.Cluster, p *plan.Plan) {
	var names []string
	for _, s := range p.Services {
		if !s.Mode.IsMock() {
			names = append(names, s.Name)
		}
	}
	dir, err := e.work(lw, p.Flow)
	n := 0
	if err == nil {
		dir = filepath.Join(dir, "logs")
		n, err = cl.SaveLogs(names, dir, e.secrets.Hide)
	}
	if err != nil {
		fmt.Fprintf(e.out(), "  warning: the logs of the services were not saved: %v\n", err)
	} else if n > 0 {
		fmt.Fprintf(e.out(), "\nlogs of the services: %s\n", dir)
	}
}

// ResetFor lists what a reset cleans in this plan: every database, S3, Redis, the queues and the Kafka consumers' lag.
func ResetFor(p *plan.Plan) agentapi.ResetRequest {
	var req agentapi.ResetRequest
	for _, name := range infra.Databases(infra.AnyLanguage) {
		c, _ := infra.Find(name)
		for _, db := range p.Infra[name] {
			req.Databases = append(req.Databases, c.(infra.Database).URL("", db))
		}
	}
	if _, ok := p.Infra["redis"]; ok {
		req.Redis = infra.RedisAddress
	}
	_, req.Kafka = p.Infra["kafka"]
	_, req.S3 = p.Infra["s3"]
	req.RabbitMQ = p.Infra[model.RabbitMQ]
	_, req.SQS = p.Infra[model.SQS]
	return req
}
