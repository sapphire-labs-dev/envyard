package runner

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// scenario runs the reset, the hooks and the stages one after the other, until one fails. The failures go to the case.
func (r *Runner) scenario(ctx context.Context, f *flowyard.File, s *flowyard.Scenario, flowVars jsonmatch.Vars, seen watched, c *Case) {
	vars := maps.Clone(flowVars)
	if vars == nil {
		vars = jsonmatch.Vars{}
	}
	defer func() {
		for _, st := range s.Steps()[len(c.Steps):] {
			c.Steps = append(c.Steps, StepResult{Line: st.Line, Text: st.Text, Role: RoleOf(*st), Skipped: true})
		}
	}()
	if err := r.arrange(ctx, f, s, vars, c); err != nil {
		c.Failures = []string{err.Error()}
		return
	}
	inPlace := slices.Concat(f.BeforeFlow, f.BeforeScenario)
	for i := range s.Stages {
		stage := &s.Stages[i]
		inPlace = append(inPlace, stage.Setup...)
		if err := r.setUp(ctx, stage, i, inPlace, s.Timeout, vars, c); err != nil {
			c.Failures = append(c.Failures, err.Error())
			return
		}
		if err := r.mark(seen); err != nil {
			c.Failures = append(c.Failures, err.Error())
			return
		}
		t := newTrial(r, s, stage, c, vars)
		if err := t.measure(); err != nil {
			c.Failures = append(c.Failures, err.Error())
			return
		}
		t.trigger()
		if err := t.watch(ctx); err != nil {
			c.Failures = append(c.Failures, err.Error())
			return
		}
		errs := t.results()
		c.Events = append(c.Events, r.trace(stage, seen, t.vars)...)
		if t.whenErr == nil && t.count(waiting) > 0 {
			errs = append(errs, fmt.Sprintf("(waited %s; set @timeout('...') to wait longer)", s.Timeout))
		}
		if c.Failures = append(c.Failures, errs...); len(errs) > 0 {
			return
		}
	}
}

// watched are the topics and buckets that the scenarios of a flow look at, and the other topics of its services.
type watched struct{ topics, others, buckets []string }

// arrange leaves the environment as every scenario of the file expects it.
func (r *Runner) arrange(ctx context.Context, f *flowyard.File, s *flowyard.Scenario, vars jsonmatch.Vars, c *Case) error {
	if r.Restore != nil {
		if err := r.Restore(ctx); err != nil {
			return fmt.Errorf("restoring what another scenario restarted: %w", err)
		}
	}
	if s.Reset || r.ResetAll {
		res, err := r.Agent.Reset(r.Reset)
		if err != nil {
			return fmt.Errorf("reset: %w", err)
		}
		if res.Waited() > slow {
			c.note("%s", waited(res))
		}
	}
	before := slices.Concat(f.BeforeFlow, f.BeforeScenario)
	if len(s.Stages) > 0 { // those of the first stage already answer what the hooks cause
		before = append(before, s.Stages[0].Setup...)
	}
	if err := r.installStubs(before, vars); err != nil {
		return err
	}
	if err := r.hooks(ctx, "Before Scenario", f.BeforeScenario, s.Timeout, vars); err != nil {
		return fmt.Errorf("Before Scenario failed: %w", err)
	}
	return nil
}

// setUp does what comes before the When of a stage. The mocks and faults of inPlace, its own included, go first.
func (r *Runner) setUp(ctx context.Context, stage *flowyard.Stage, n int, inPlace []flowyard.Step, timeout time.Duration, vars jsonmatch.Vars, c *Case) error {
	if n > 0 && slices.ContainsFunc(stage.Setup, flowyard.Step.IsMock) {
		if err := r.installStubs(inPlace, vars); err != nil {
			return err
		}
	}
	for _, st := range stage.Setup {
		role := RoleOf(st)
		start, seen := time.Now(), ""
		var err error
		if !st.IsMock() {
			r.progress(c, st.Line, role, Running, "")
			seen, err = r.perform(ctx, st, timeout, vars)
		}
		res := StepResult{Line: st.Line, Text: st.Text, Role: role, OK: err == nil, Seen: seen, At: start, Took: time.Since(start)}
		if err != nil {
			res.Msg = err.Error()
		}
		c.Steps = append(c.Steps, res)
		r.progress(c, st.Line, role, statusOf(res.OK), res.Msg)
		if err != nil {
			return fmt.Errorf("line %d: %w", st.Line, err)
		}
	}
	return nil
}

// mark makes what happened until now not count.
func (r *Runner) mark(seen watched) error {
	if err := r.Agent.Clear(r.Recorded); err != nil {
		return err
	}
	if topics := slices.Concat(seen.topics, seen.others); len(topics) > 0 {
		if err := r.Agent.Mark(topics); err != nil {
			return err
		}
	}
	for _, b := range r.Brokers {
		if err := r.Agent.MarkBroker(b); err != nil {
			return err
		}
	}
	if len(seen.buckets) > 0 {
		return r.Agent.MarkBuckets(seen.buckets)
	}
	return nil
}

// state is how a Then is doing.
type state int

const (
	waiting state = iota // it did not happen yet
	holding              // fine so far, but it may still stop being so: Then not, exactly, at most
	passed
	broken // it cannot pass any more
)

// trial is a stage from its trigger on.
//
// A check passes as soon as what it describes is seen (up to the timeout). One that limits how many times it happens
// fails as soon as there are too many, and is watched until the others are done and the flow is over (see settled).
type trial struct {
	r     *Runner
	s     *flowyard.Scenario
	stage *flowyard.Stage
	c     *Case

	start   time.Time
	took    time.Duration // of the trigger
	resp    *agentapi.HTTPResult
	whenErr error

	vars  jsonmatch.Vars // of the scenario: the next stage uses them too
	owner map[string]int // variable -> the Then that captures it: the first one that has it

	state []state // by the index of the Then
	msg   []string
	seen  []string
	ended []time.Time // when it was known
	from  []float64   // what the metrics had before the trigger

	quiet    time.Time // since when nothing happens
	activity agentapi.Activity
}

func newTrial(r *Runner, s *flowyard.Scenario, stage *flowyard.Stage, c *Case, vars jsonmatch.Vars) *trial {
	n := len(stage.Thens)
	t := &trial{r: r, s: s, stage: stage, c: c, vars: vars, owner: map[string]int{},
		state: make([]state, n), msg: make([]string, n), seen: make([]string, n), ended: make([]time.Time, n), from: make([]float64, n)}
	for i, st := range stage.Thens {
		if st.Min == 0 || st.Still {
			t.state[i] = holding
		} else {
			t.msg[i] = "not checked"
		}
		if st.Negated || st.Still {
			continue
		}
		for _, v := range st.Vars() {
			_, known := vars[v]
			if _, owned := t.owner[v]; !known && !owned {
				t.owner[v] = i
			}
		}
	}
	return t
}

func (t *trial) count(s state) int {
	n := 0
	for _, other := range t.state {
		if other == s {
			n++
		}
	}
	return n
}

// measure keeps the metrics whose change is checked.
func (t *trial) measure() error {
	for i, st := range t.stage.Thens {
		if st.Kind != flowyard.Metrics || (st.Change != flowyard.IncreasesBy && st.Change != flowyard.DoesNotChange) {
			continue
		}
		m, err := t.r.metric(st)
		if err != nil {
			return fmt.Errorf("line %d: %w", st.Line, err)
		}
		t.from[i] = m.value
	}
	return nil
}

// trigger performs the When. If it fails, whatever happened until then is still checked (once) and traced: it tells
// where the flow stopped.
func (t *trial) trigger() {
	when := *t.stage.When
	t.start = time.Now()
	t.r.progress(t.c, when.Line, "when", Running, "")
	t.resp, t.whenErr = t.r.act(when, t.s.Timeout, t.vars)
	t.took = time.Since(t.start)
	if t.whenErr != nil {
		t.resp = nil
		t.r.progress(t.c, when.Line, "when", Failed, t.whenErr.Error())
	} else {
		t.r.progress(t.c, when.Line, "when", Passed, "")
	}
	for _, st := range t.stage.Thens {
		t.r.progress(t.c, st.Line, "then", Running, "")
	}
}

// watch checks the Then lines until there is nothing to wait for.
func (t *trial) watch(ctx context.Context) error {
	deadline := t.start.Add(t.s.Timeout)
	for {
		for i := range t.stage.Thens {
			if err := t.look(i); err != nil {
				return fmt.Errorf("line %d: %w", t.stage.Thens[i].Line, err)
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if t.whenErr != nil || time.Now().After(deadline) ||
			(t.count(waiting) == 0 && (t.count(holding) == 0 || t.settled())) {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-time.After(t.r.Poll):
		}
	}
}

// idle is how long nothing has to happen for the flow to be over, when the scenario does not say.
const idle = 600 * time.Millisecond

// settled says whether the checks that hold watched for long enough: for @settle or, without it, until the services have
// nothing more to do, as far as it can be seen from outside.
func (t *trial) settled() bool {
	if now := time.Now(); now.After(t.start.Add(min(t.s.Settle, t.s.Timeout))) {
		if !t.s.Fixed && t.activity.Busy {
			t.c.note("it watched for all of the %s: %s", t.s.Settle, t.activity.Why)
		}
		return true
	}
	if t.s.Fixed || len(t.r.Brokers) > 0 { // what waits in a queue is not seen
		return false
	}
	now, err := t.r.Agent.Activity(agentapi.ActivityRequest{Services: t.r.Recorded, Kafka: t.r.Kafka})
	if err != nil || now.Busy || t.quiet.IsZero() || now != t.activity {
		t.quiet, t.activity = time.Now(), now
		return false
	}
	return time.Since(t.quiet) >= idle
}

// look checks a Then once, if there is still something to know about it. Its error fails the scenario at once.
func (t *trial) look(i int) error {
	st := t.stage.Thens[i]
	if t.state[i] == passed || t.state[i] == broken {
		return nil
	}
	if v, owner := t.missingVar(i); v != "" {
		if t.state[i] == waiting {
			t.msg[i] = fmt.Sprintf("not checked: it needs $%s, which line %d did not capture", v, t.stage.Thens[owner].Line)
			if t.state[owner] == broken {
				t.state[i] = broken // it never will
			}
		}
		return nil
	}
	if t.whenErr != nil && st.Kind == flowyard.HTTPResponds {
		t.msg[i] = fmt.Sprintf("[%s] did not respond", st.Service)
		return nil
	}
	got, err := t.r.check(st, t.resp, t.known(i), t.from[i])
	if err != nil {
		if t.whenErr == nil {
			return err
		}
		if t.msg[i] = err.Error(); t.state[i] == holding { // the When's error is the one to report
			t.state[i] = passed
		}
		return nil
	}
	t.judge(i, got)
	t.seen[i], t.ended[i] = got.seen, time.Now()
	return nil
}

// judge decides how a Then is doing by what was found.
func (t *trial) judge(i int, got found) {
	st := t.stage.Thens[i]
	switch {
	case st.Max >= 0 && got.n > st.Max:
		t.state[i], t.msg[i] = broken, tooMany(st, got)
		t.r.progress(t.c, st.Line, "then", Failed, t.msg[i])
	case st.Still && got.n < st.Min:
		t.state[i], t.msg[i] = broken, "it has to be there until the end, and it is not: "+got.why
		t.r.progress(t.c, st.Line, "then", Failed, t.msg[i])
	case st.Still:
		t.state[i], t.msg[i] = holding, ""
	case got.n < st.Min:
		t.state[i], t.msg[i] = waiting, got.why
		if got.n > 0 {
			t.msg[i] = fmt.Sprintf("it happened %s, expected %s", times(got.n), expected(st))
		}
		if st.Kind == flowyard.HTTPResponds {
			t.state[i] = broken // the response is already known
		}
	case st.Max >= 0:
		t.state[i], t.msg[i] = holding, ""
		t.capture(i, got)
	default:
		t.state[i], t.msg[i] = passed, ""
		t.capture(i, got)
		t.r.progress(t.c, st.Line, "then", Passed, "")
	}
}

func (t *trial) capture(i int, got found) {
	for v, value := range got.vars {
		if _, has := t.vars[v]; !has || t.owner[v] == i {
			t.vars[v] = value
		}
	}
}

// known are the variables that the Then at index i compares with. Those that it captures itself are not there: it is
// looked at many times, and every one that matches counts.
func (t *trial) known(i int) jsonmatch.Vars {
	if t.stage.Thens[i].Max < 0 {
		return t.vars
	}
	out := maps.Clone(t.vars)
	for v, owner := range t.owner {
		if owner == i {
			delete(out, v)
		}
	}
	return out
}

// missingVar returns a variable the Then at index i has to wait for, and the index of the line that captures it.
func (t *trial) missingVar(i int) (string, int) {
	for _, v := range t.stage.Thens[i].Vars() {
		if _, ok := t.vars[v]; !ok {
			if owner, has := t.owner[v]; has && owner != i {
				return v, owner
			}
		}
	}
	return "", 0
}

// results fills the steps of the case and returns the failures.
func (t *trial) results() []string {
	var errs []string
	when := StepResult{Line: t.stage.When.Line, Text: t.stage.When.Text, Role: "when", OK: true, At: t.start, Took: t.took}
	if t.whenErr != nil {
		when.OK, when.Msg = false, t.whenErr.Error()
		errs = append(errs, fmt.Sprintf("When (line %d): %v", when.Line, t.whenErr))
	} else if t.resp != nil {
		when.Msg, when.Seen = fmt.Sprintf("answered %d", t.resp.Status), answer(t.resp)
	}
	t.c.Steps = append(t.c.Steps, when)
	for i, st := range t.stage.Thens {
		ok := t.state[i] == passed || t.state[i] == holding
		res := StepResult{Line: st.Line, Text: st.Text, Role: "then", OK: ok, Seen: t.seen[i], At: t.start}
		if !t.ended[i].IsZero() {
			res.Took = t.ended[i].Sub(t.start)
		}
		if !ok {
			res.Msg = t.msg[i]
			errs = append(errs, fmt.Sprintf("line %d: %s", st.Line, res.Msg))
		}
		t.c.Steps = append(t.c.Steps, res)
	}
	return errs
}

// RoleOf is what a line does, as StepResult has it.
func RoleOf(st flowyard.Step) string {
	word, _, _ := strings.Cut(st.Text, " ")
	switch word {
	case "When", "Then", "Given", "Wait", "Fault", "Restart":
		return strings.ToLower(word)
	}
	return "mock"
}

func times(n int) string {
	if n == 1 {
		return "1 time"
	}
	return fmt.Sprintf("%d times", n)
}

// expected says how many times a check has to happen.
func expected(st flowyard.Step) string {
	switch {
	case st.Max < 0:
		return fmt.Sprintf("at least %d", st.Min)
	case st.Min == 0:
		return fmt.Sprintf("at most %d", st.Max)
	}
	return fmt.Sprintf("exactly %d", st.Min)
}

// tooMany says what happened and must not, or not so many times.
func tooMany(st flowyard.Step, got found) string {
	what := fmt.Sprintf("[%s] published to (%s)", st.Service, st.Topic)
	switch st.Kind {
	case flowyard.Metrics:
		return got.why
	case flowyard.HTTPRequest:
		what = fmt.Sprintf("[%s] called [%s] with %s %s", st.Service, st.Target, st.Method, st.Path)
	case flowyard.S3Output:
		what = fmt.Sprintf("[%s] wrote (%s/%s)", st.Service, st.Bucket, st.Key)
	case flowyard.RedisKey:
		what = fmt.Sprintf("the Redis key %q is there", st.RedisKey)
	case flowyard.MessageOutput:
		if st.Broker != model.Kafka {
			what = fmt.Sprintf("[%s] published to %s (%s)", st.Service, st.Broker, st.Topic)
		}
	}
	if st.Negated {
		return what + ", but the scenario says it must not"
	}
	return fmt.Sprintf("%s %s, expected %s", what, times(got.n), expected(st))
}
