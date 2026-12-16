// Package runner executes .flowyard scenarios against a deployed flow through the in-cluster agent.
package runner

import (
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Agent is what the runner needs from the agent (an interface so it can be faked in tests).
type Agent interface {
	HTTP(agentapi.HTTPAction) (agentapi.HTTPResult, error)
	Produce(agentapi.ProduceAction) error
	KafkaMocks([]agentapi.KafkaMock) error
	RawTopics(topics map[string]agentapi.Schema) error
	Mark(topics []string) error
	Messages(topic string) ([]agentapi.Message, error)
	Records(service string) ([]agentapi.Record, error)
	Clear(services []string) error
	Stubs(service string, stubs []agentapi.Stub) error
	SQL(agentapi.SQLRequest) (agentapi.SQLResult, error)
	Mongo(agentapi.MongoRequest) (agentapi.MongoResult, error)
	PutObject(agentapi.PutObject) error
	PutFile(o agentapi.PutObject, file string) error
	MarkBuckets(buckets []string) error
	Objects(bucket, key string) ([]agentapi.Object, error)
	Send(broker string, a agentapi.ProduceAction) error
	MarkBroker(broker string) error
	Sent(broker string) ([]agentapi.Message, error)
	Redis(agentapi.RedisRequest) (agentapi.RedisResult, error)
	Fault(service string, f agentapi.Fault) error
	Activity(agentapi.ActivityRequest) (agentapi.Activity, error)
	Reset(agentapi.ResetRequest) (agentapi.ResetResult, error)
}

// Runner runs the scenarios of one flow.
type Runner struct {
	LW       *model.LoadedWorkspace
	Agent    Agent
	Out      io.Writer
	Recorded []string              // services behind proxies (every deployed service with an HTTP port)
	Workers  []string              // deployed services without one
	Brokers  []string              // RabbitMQ and SQS, when they are deployed
	ResetAll bool                  // --reset: reset before every scenario
	Reset    agentapi.ResetRequest // what a reset cleans (from the plan's infra)
	// ResetFlow is what @reset('flow') cleans: what a reset does, but not the rows that came with the deploy.
	ResetFlow agentapi.ResetRequest
	Poll      time.Duration  // between checks; default 500ms
	Progress  func(Progress) // optional: told about each scenario and line as the run goes

	Kafka bool // the flow has it
	// Restart restarts a service with some environment variables changed (nil: without it), and waits for it. Restore
	// gives back to those that were restarted so what they had.
	Restart func(ctx context.Context, service string, env map[string]*string) error
	Restore func(ctx context.Context) error
	// Logs is what a service wrote since a moment, "" when it does not run for real.
	Logs func(ctx context.Context, service string, since time.Time) string

	stubbed map[string]bool // services whose proxy currently has stubs
	faulty  map[string]bool // services with a Fault
	mocking bool            // there are Kafka mocks listening
}

// Status is the state of a scenario or a line while the flow runs.
type Status string

// Statuses reported through Runner.Progress.
const (
	Running Status = "running"
	Passed  Status = "passed"
	Failed  Status = "failed"
	Skipped Status = "skipped" // something before it failed
	// Cancelled is neither: the run ended before it was known.
	Cancelled Status = "cancelled"
)

// Progress is a live update: a scenario (Line 0, Role "scenario") or one of its lines changed status.
type Progress struct {
	Flow, File, Scenario string
	Line                 int
	Role                 string // "scenario" or the one of a StepResult
	Status               Status
	Msg                  string
}

func (r *Runner) progress(c *Case, line int, role string, st Status, msg string) {
	if r.Progress != nil {
		r.Progress(Progress{Flow: c.Flow, File: c.File, Scenario: c.Name, Line: line, Role: role, Status: st, Msg: msg})
	}
}

func statusOf(ok bool) Status {
	if ok {
		return Passed
	}
	return Failed
}

// Case is the outcome of one scenario, with what happened (for reports).
type Case struct {
	Flow, File, Name string
	Line             int
	Started          time.Time
	Duration         time.Duration
	Failures         []string
	Steps            []StepResult // its lines, in file order
	Events           []Event      // what happened after each trigger, in time order
	Logs             []Log        // when it failed: of the services that took part, while it ran
	Notes            []string     // where its time went, when that is not in its lines
}

// slow is what is worth a note.
const slow = 2 * time.Second

func (c *Case) note(format string, a ...any) {
	c.Notes = append(c.Notes, fmt.Sprintf(format, a...))
}

// Log is what a service wrote, with the time of each line.
type Log struct{ Service, Text string }

// Version is what a service ran.
type Version struct {
	Image  string // with its tag
	Digest string // "sha256:..."; the tag may be another image tomorrow
	Source string // where its manifest, and its code when it was built here, came from
}

// Hide changes every text of the case that came from the services.
func (c *Case) Hide(hide func(string) string) {
	for i := range c.Failures {
		c.Failures[i] = hide(c.Failures[i])
	}
	for i := range c.Steps {
		c.Steps[i].Msg, c.Steps[i].Seen = hide(c.Steps[i].Msg), hide(c.Steps[i].Seen)
	}
	for i := range c.Logs {
		c.Logs[i].Text = hide(c.Logs[i].Text)
	}
	for i := range c.Events {
		e := &c.Events[i]
		for _, s := range []*string{&e.Path, &e.Request, &e.Response, &e.Topic, &e.Error} {
			*s = hide(*s)
		}
		for k, v := range e.Headers {
			e.Headers[k] = hide(v)
		}
	}
}

// Result of a flow run.
type Result struct {
	Passed, Failed int
	Cases          []Case
	Versions       map[string]map[string]Version // flow -> service that ran for real
}

// Add merges another result.
func (r *Result) Add(o Result) {
	r.Passed += o.Passed
	r.Failed += o.Failed
	r.Cases = append(r.Cases, o.Cases...)
	if r.Versions == nil {
		r.Versions = map[string]map[string]Version{}
	}
	maps.Copy(r.Versions, o.Versions)
}

// RunFlow executes every scenario of the flow; hooks of a file apply to that file's scenarios. When ctx ends, the
// scenario that runs and those after it are not in the result.
func (r *Runner) RunFlow(ctx context.Context, fl *flowyard.Flow) Result {
	if r.Poll == 0 {
		r.Poll = 500 * time.Millisecond
	}
	r.stubbed, r.faulty = map[string]bool{}, map[string]bool{}
	var res Result
	seen := watched{fl.Topics(model.Kafka), r.otherTopics(fl.Topics(model.Kafka)), fl.Buckets()}
	var rawErr error
	if len(seen.topics) > 0 {
		rawErr = r.rawTopics(slices.Concat(seen.topics, seen.others))
	}
	for _, f := range fl.Files {
		if len(f.Scenarios) == 0 {
			continue
		}
		fmt.Fprintf(r.Out, "\n%s\n", f.Path)
		hookErr, vars := rawErr, jsonmatch.Vars{}
		if hookErr == nil && f.ResetFlow {
			var was agentapi.ResetResult
			if was, hookErr = r.Agent.Reset(r.ResetFlow); was.Waited() > slow {
				fmt.Fprintf(r.Out, "  %s\n", waited(was))
			}
		}
		if hookErr == nil {
			hookErr = r.installStubs(f.BeforeFlow, vars)
		}
		if hookErr == nil {
			hookErr = r.hooks(ctx, "Before Flow", f.BeforeFlow, f.Timeout, vars)
		}
		passed := map[string]bool{}
		for i := range f.Scenarios {
			if ctx.Err() != nil {
				return res
			}
			s := &f.Scenarios[i]
			start := time.Now()
			c := Case{Flow: fl.Name, File: f.Path, Name: s.Name, Line: s.Line, Started: start}
			r.progress(&c, 0, "scenario", Running, "")
			missing := slices.IndexFunc(s.Depends, func(d string) bool { return !passed[d] })
			switch {
			case hookErr != nil:
				c.Failures = []string{"Before Flow failed: " + hookErr.Error()}
			case missing >= 0:
				c.Failures = []string{fmt.Sprintf("not run: it depends on '%s', which did not pass", s.Depends[missing])}
			default:
				r.scenario(ctx, f, s, vars, seen, &c)
			}
			if ctx.Err() != nil { // its failures only say so
				r.progress(&c, 0, "scenario", Cancelled, "")
				fmt.Fprintf(r.Out, "  CANCELLED  %s\n", s.Name)
				return res
			}
			c.Duration = time.Since(start)
			if len(c.Failures) > 0 && len(c.Steps) > 0 {
				c.Logs = r.logsOf(ctx, s, &c)
			}
			r.putBack(ctx, s, &c)
			errs := c.Failures
			passed[s.Name] = len(errs) == 0
			for _, st := range c.Steps {
				status := statusOf(st.OK)
				if st.Skipped {
					status = Skipped
				}
				r.progress(&c, st.Line, st.Role, status, st.Msg)
			}
			r.progress(&c, 0, "scenario", statusOf(len(errs) == 0), strings.Join(errs, "\n"))
			res.Cases = append(res.Cases, c)
			if len(errs) > 0 {
				r.fail(s, errs)
				res.Failed++
			} else {
				fmt.Fprintf(r.Out, "  PASS  %s\n", s.Name)
				res.Passed++
			}
			for _, n := range c.Notes {
				fmt.Fprintf(r.Out, "        %s\n", n)
			}
		}
	}
	r.RemoveStubs(r.Agent)
	if r.Restore != nil {
		if err := r.Restore(ctx); err != nil {
			fmt.Fprintf(r.Out, "warning: a service keeps what a Restart line changed: %v\n", err)
		}
	}
	return res
}

// waited says what a reset waited for.
func waited(res agentapi.ResetResult) string {
	out := fmt.Sprintf("the reset waited %s until every message was read: %s", res.Waited().Round(100*time.Millisecond), strings.Join(res.Behind, ", "))
	if res.Waited() > 10*time.Second {
		out += ". If it uses Kafka Streams, a shorter commit.interval.ms makes it faster"
	}
	return out
}

// putBack undoes what the Restart lines of a scenario changed. It is not in its time, and neither in the one of the next.
// If it fails, the next scenario tries again and says so.
func (r *Runner) putBack(ctx context.Context, s *flowyard.Scenario, c *Case) {
	if r.Restore == nil || !slices.ContainsFunc(s.Steps(), func(st *flowyard.Step) bool { return st.Kind == flowyard.Restart }) {
		return
	}
	start := time.Now()
	if err := r.Restore(ctx); err == nil && time.Since(start) > slow {
		c.note("then it took %s to give back what Restart changed", time.Since(start).Round(100*time.Millisecond))
	}
}

// otherTopics are those that the services of the flow publish to and no scenario names. They are only for the diagram.
func (r *Runner) otherTopics(named []string) []string {
	var out []string
	for _, name := range slices.Concat(r.Recorded, r.Workers) {
		svc := r.LW.Services[name]
		if svc == nil {
			continue
		}
		for _, e := range svc.Manifest.Provides.Events {
			if a := e.Address(); r.Kafka && a.Broker == model.Kafka && !slices.Contains(named, a.Name) && !slices.Contains(out, a.Name) {
				out = append(out, a.Name)
			}
		}
	}
	return out
}

// logsOf is what the services that took part in a scenario wrote while it ran: those of its lines, those that called or
// were called, and those that read what was published.
func (r *Runner) logsOf(ctx context.Context, s *flowyard.Scenario, c *Case) []Log {
	if r.Logs == nil {
		return nil
	}
	var names []string
	add := func(name string) {
		if !slices.Contains(names, name) && (slices.Contains(r.Recorded, name) || slices.Contains(r.Workers, name)) {
			names = append(names, name)
		}
	}
	for _, st := range s.Steps() {
		add(st.Service)
		add(st.Target)
	}
	for _, e := range c.Events {
		add(e.From)
		add(e.To)
		for _, name := range r.LW.Names() {
			if e.Topic != "" && r.LW.Services[name].Manifest.Reads(model.Address{Broker: e.Kind, Name: e.Topic}) {
				add(name)
			}
		}
	}
	var out []Log
	for _, name := range names {
		if text := r.Logs(ctx, name, c.Started); text != "" {
			out = append(out, Log{name, text})
		}
	}
	return out
}

// RemoveStubs leaves no Mock answers or faults behind for whoever uses the environment next. RunFlow does it, unless its context
// ends: then it takes an agent that can still be asked.
func (r *Runner) RemoveStubs(agent Agent) {
	r.Agent = agent
	_ = r.installStubs(nil, nil)
}

func (r *Runner) fail(s *flowyard.Scenario, errs []string) {
	fmt.Fprintf(r.Out, "  FAIL  %s\n", s.Name)
	for _, e := range errs {
		for i, line := range strings.Split(e, "\n") {
			if i == 0 {
				fmt.Fprintf(r.Out, "        - %s\n", line)
			} else {
				fmt.Fprintf(r.Out, "          %s\n", line)
			}
		}
	}
}
