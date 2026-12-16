package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

// TestOptions configures `test`.
type TestOptions struct {
	Plan       plan.Options
	Deploy     DeployOptions
	SkipDeploy bool
	Reset      bool               // reset before every scenario
	KeepData   bool               // leave what other runs left, when the environment is reused
	Only       flowyard.Selection // nil: every scenario
	Together   bool               // all the flows in one environment
}

// Test deploys each flow and runs its scenarios, one flow at a time, or all of them in one environment (Together). A flow
// that cannot be planned, deployed or reached counts as failed (all its scenarios) and the next one runs; only a cluster
// that does not come up stops everything, or ctx: then the result has what had finished by then. Modes
// (flow -> service -> mode) feed the reports.
func (e *Engine) Test(ctx context.Context, lw *model.LoadedWorkspace, cat *flowyard.Catalog, flows []string, opt TestOptions) (runner.Result, map[string]map[string]string, error) {
	total := runner.Result{}
	modes := map[string]map[string]string{}
	e.clock = clock{}
	defer e.sayTime()
	release, err := e.lock(ctx, lw)
	if err != nil {
		return total, modes, err
	}
	defer release()

	// each environment has one flow, or all of those without errors
	var environments [][]*flowyard.Flow
	var all []*flowyard.Flow
	for _, name := range flows {
		fl, err := cat.Get(name)
		if err != nil && cat.Flows[name] == nil {
			return total, modes, err
		}
		total.Add(e.broken(name, cat.Broken(name), opt.Only))
		switch {
		case err != nil || opt.of(fl).Scenarios() == 0:
		case opt.Together:
			all = append(all, fl)
		default:
			environments = append(environments, []*flowyard.Flow{fl})
		}
	}
	if len(all) > 0 {
		environments = append(environments, all)
	}

	for _, flows := range environments {
		err := e.testIn(ctx, lw, flows, opt, modes, &total)
		e.hiding.Flush()
		if err != nil {
			return total, modes, err
		}
	}
	return total, modes, nil
}

// testIn runs flows in one environment. Its error is of what stops everything.
func (e *Engine) testIn(ctx context.Context, lw *model.LoadedWorkspace, flows []*flowyard.Flow, opt TestOptions,
	modes map[string]map[string]string, total *runner.Result) error {
	failed := func(fl *flowyard.Flow, err error) {
		err = e.hide(err)
		fmt.Fprintf(e.out(), "\nerror: flow '%s' did not run: %v\n", fl.Name, err)
		total.Add(e.notRun(opt.of(fl), err))
	}
	j, err := e.environment(ctx, lw, flows, opt, modes)
	if ctx.Err() != nil {
		return ErrCancelled
	}
	if err != nil {
		for _, fl := range flows {
			failed(fl, err)
		}
		var down clusterError
		if errors.As(err, &down) {
			return err
		}
		return nil
	}
	for _, fl := range flows {
		e.emit(Event{Type: "stage", Flow: fl.Name, Stage: StageRun, Status: runner.Running})
		res, err := j.run(ctx, opt.of(fl), opt)
		j.fresh = false
		bad := ended(ctx, err)
		if bad == nil && res.Failed > 0 {
			bad = fmt.Errorf("%d scenario(s) failed", res.Failed)
		}
		e.done(fl.Name, StageRun, bad)
		if err != nil && ctx.Err() == nil {
			failed(fl, err)
			continue
		}
		total.Add(res)
		if ctx.Err() != nil {
			return ErrCancelled
		}
	}
	return nil
}

// of is the part of a flow that runs.
func (o TestOptions) of(fl *flowyard.Flow) *flowyard.Flow {
	if o.Only == nil {
		return fl
	}
	return fl.Only(o.Only)
}

// environment plans what the flows need and deploys it, unless it is there.
func (e *Engine) environment(ctx context.Context, lw *model.LoadedWorkspace, flows []*flowyard.Flow, opt TestOptions,
	modes map[string]map[string]string) (*job, error) {
	opt.Plan.Deployed = opt.SkipDeploy
	p, err := PlanTogether(lw, flows, opt.Plan)
	if err != nil {
		return nil, err
	}
	if e.OnPlan != nil {
		e.OnPlan(lw, p)
	}
	e.emit(Event{Type: "plan", Flow: p.Flow, Plan: ViewOf(p)})
	var used []string
	for _, fl := range flows {
		modes[fl.Name] = map[string]string{}
		for _, s := range p.Services {
			modes[fl.Name][s.Name] = strings.Replace(s.Mode.String(), " (OpenAPI)", "", 1)
		}
		used = append(used, fl.Secrets()...)
	}
	if e.secrets, err = e.readSecrets(used); err != nil {
		return nil, err
	}
	env, err := e.readSecrets(envSecrets(lw, p))
	if err != nil && !opt.SkipDeploy { // without a deploy they are only there to be hidden
		return nil, err
	}
	maps.Copy(e.secrets, env)
	j := e.job(lw, p)
	if opt.SkipDeploy {
		return j, nil
	}
	if _, err := j.deploy(ctx, opt.Deploy); err != nil {
		if flow, _ := j.cl.Active(ctx); flow == p.Flow {
			j.saveLogs(ctx)
		}
		return nil, err
	}
	return j, nil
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

// broken counts as failed the chosen scenarios that have errors. The others of the flow run without them.
func (e *Engine) broken(flow string, list []flowyard.Broken, only flowyard.Selection) runner.Result {
	var res runner.Result
	for _, b := range list {
		c := runner.Case{Flow: flow, File: b.File.Path, Name: "(no scenario)"}
		if b.Scenario != nil {
			if only != nil && !only(b.File, b.Scenario) {
				continue
			}
			c.Name, c.Line = b.Scenario.Name, b.Scenario.Line
		}
		c.Failures = []string{"it did not run, because of what is written in it (envyard check):\n" + strings.Join(b.Errors, "\n")}
		fmt.Fprintf(e.out(), "\n  FAIL  %s\n        - %s\n", c.Name, strings.ReplaceAll(c.Failures[0], "\n", "\n          "))
		res.Failed++
		res.Cases = append(res.Cases, c)
		e.emit(Event{Type: "progress", Flow: flow, Progress: &runner.Progress{Flow: flow, File: c.File, Scenario: c.Name,
			Role: "scenario", Status: runner.Failed, Msg: c.Failures[0]}})
	}
	return res
}

// run runs the scenarios of a flow that is deployed.
func (j *job) run(ctx context.Context, fl *flowyard.Flow, opt TestOptions) (runner.Result, error) {
	fmt.Fprintf(j.out(), "\n==> running flow '%s'\n", fl.Name)
	j.clock.phase("connect")
	agent, stop, err := j.agent(ctx)
	if err != nil {
		return runner.Result{}, err
	}
	defer stop()
	if err := agent.Reach(addresses(j.lw, j.p)); err != nil {
		return runner.Result{}, err
	}
	j.clock.phase("consumers")
	if err := j.consumers(ctx, agent); err != nil {
		return runner.Result{}, err
	}
	r, err := j.runner(agent, opt.Reset)
	if err != nil {
		return runner.Result{}, err
	}
	if opt.SkipDeploy {
		j.changed = true // maybe, by a run that was cut
		if err := r.Restore(ctx); err != nil {
			return runner.Result{}, err
		}
	}
	j.clock.phase("clean")
	if err := j.clean(agent, r, opt.KeepData); err != nil {
		return runner.Result{}, err
	}
	j.clock.phase("scenarios")
	res := r.RunFlow(ctx, fl.WithSecrets(j.secrets))
	j.clock.phase("results")
	res.Versions = map[string]map[string]runner.Version{fl.Name: j.versions(ctx)}
	for i := range res.Cases {
		res.Cases[i].Hide(j.secrets.Hide)
	}
	if ctx.Err() != nil {
		last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		r.RemoveStubs(agent.WithContext(last))
		return res, ErrCancelled
	}
	if res.Failed > 0 {
		j.saveLogs(ctx)
	}
	return res, nil
}

// versions are the images that the real services run.
func (j *job) versions(ctx context.Context) map[string]runner.Version {
	digests, err := j.cl.Digests(ctx)
	if err != nil && ctx.Err() == nil {
		j.say("warning: the digests of the images are not known: %v", err)
	}
	out := map[string]runner.Version{}
	for _, s := range j.p.Services {
		if !s.Mode.IsMock() {
			out[s.Name] = runner.Version{Image: s.Image, Digest: digests[s.Name], Source: j.lw.MustService(s.Name).Source}
		}
	}
	return out
}

// runner is what runs the scenarios, told what the flow has.
func (j *job) runner(agent *runner.AgentClient, reset bool) (*runner.Runner, error) {
	clean, err := j.resetFor()
	if err != nil {
		return nil, err
	}
	r := &runner.Runner{LW: j.lw, Agent: agent, Out: j.out(), ResetAll: reset, Reset: clean,
		Progress: func(pr runner.Progress) {
			pr.Msg = j.secrets.Hide(pr.Msg)
			j.emit(Event{Type: "progress", Flow: pr.Flow, Progress: &pr})
		}}
	for _, s := range j.p.Services {
		if j.lw.MustService(s.Name).Manifest.Worker {
			r.Workers = append(r.Workers, s.Name)
		} else {
			r.Recorded = append(r.Recorded, s.Name) // every other service, real or mock, is behind a proxy
		}
	}
	r.Logs = func(ctx context.Context, service string, since time.Time) string {
		if !j.p.Real(service) {
			return ""
		}
		return j.cl.LogSince(ctx, service, since)
	}
	_, r.Kafka = j.p.Infra[model.Kafka]
	restarted := func(ctx context.Context, services ...string) error {
		if err := j.cl.WaitRollouts(ctx, services, DefaultTimeout); err != nil {
			return err
		}
		return j.consumers(ctx, agent)
	}
	r.Restart = func(ctx context.Context, service string, env map[string]*string) error {
		if !j.p.Real(service) {
			return fmt.Errorf("[%s] does not run for real in this flow", service)
		}
		j.changed = j.changed || len(env) > 0
		if err := j.cl.Restart(ctx, service, env); err != nil {
			return err
		}
		return restarted(ctx, service)
	}
	r.Restore = func(ctx context.Context) error {
		if !j.changed {
			return nil
		}
		services, err := j.cl.RestoreEnv(ctx)
		if err != nil {
			return err
		}
		j.changed = false
		if len(services) == 0 {
			return nil
		}
		return restarted(ctx, services...)
	}
	for _, b := range []string{model.RabbitMQ, model.SQS} {
		if _, ok := j.p.Infra[b]; ok {
			r.Brokers = append(r.Brokers, b)
		}
	}
	return r, nil
}

// agent reaches the agent in the cluster, until stop.
func (j *job) agent(ctx context.Context) (agent *runner.AgentClient, stop func(), err error) {
	url, stop, err := j.cl.Forward(ctx, agentapi.AgentName, agentapi.AgentPort)
	if err != nil {
		return nil, nil, err
	}
	agent = runner.NewAgentClient(ctx, url)
	if err := agent.WaitHealthy(15 * time.Second); err != nil {
		stop()
		return nil, nil, err
	}
	return agent, stop, nil
}

// consumersTimeout covers the session timeout of the usual Kafka clients (45s) plus the rebalances after it: that
// is how long a partition may stay with a pod that stopped without leaving its group.
const consumersTimeout = 2 * time.Minute

func notName(r rune) bool { return r == ' ' || r == ',' || r == ':' }

// consumers waits until the services read the topics they declare. It only warns: a service may read without
// a consumer group, which Kafka does not show.
func (j *job) consumers(ctx context.Context, agent *runner.AgentClient) error {
	if len(j.p.Consumers) == 0 {
		return nil
	}
	want := map[string][]agentapi.Consumer{}
	for _, c := range j.p.Consumers {
		want[c.From.Broker] = append(want[c.From.Broker], agentapi.Consumer{Service: c.Service, Topic: c.From.Name})
	}
	j.say("waiting for the consumers")
	start := time.Now()
	pending := func() ([]string, error) {
		var out []string
		for _, broker := range model.SortedKeys(want) {
			some, err := agent.PendingConsumers(broker, want[broker])
			if err != nil {
				return nil, err
			}
			out = append(out, some...)
		}
		return out, nil
	}
	left, err := runner.WaitConsumers(ctx, pending, consumersTimeout, 500*time.Millisecond)
	if err != nil {
		return err
	}
	if len(left) == 0 {
		j.say("consumers ready after %.1fs", time.Since(start).Seconds())
	}
	for _, l := range left {
		j.say("warning: after %s, %s; the scenarios may lose messages", consumersTimeout, l)
	}
	for _, s := range j.p.Services { // why they do not read is usually there
		if !slices.ContainsFunc(left, func(l string) bool { return slices.Contains(strings.FieldsFunc(l, notName), s.Name) }) {
			continue
		}
		if log := j.cl.ServiceLog(ctx, s.Name, 15); log != "" {
			j.say("--- end of the log of %s ---\n%s", s.Name, log)
		}
	}
	return nil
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
func (j *job) saveLogs(ctx context.Context) {
	var names []string
	for _, s := range j.p.Services {
		if !s.Mode.IsMock() {
			names = append(names, s.Name)
		}
	}
	dir, err := j.work()
	n := 0
	if err == nil {
		dir = filepath.Join(dir, "logs")
		n, err = j.cl.SaveLogs(ctx, names, dir, j.secrets.Hide)
	}
	if err != nil {
		j.say("warning: the logs of the services were not saved: %v", err)
	} else if n > 0 {
		fmt.Fprintf(j.out(), "\nlogs of the services: %s\n", dir)
	}
}

// resetFor lists what a reset cleans in this plan.
func (j *job) resetFor() (agentapi.ResetRequest, error) {
	var req agentapi.ResetRequest
	for _, name := range model.SortedKeys(j.p.Infra) {
		c, err := infra.In(j.lw, name)
		if err != nil {
			return req, err
		}
		if r, ok := infra.As[infra.Resetter](c); ok {
			if err := r.Reset(j.flowFor(name), &req); err != nil {
				return req, err
			}
		}
	}
	return req, nil
}
