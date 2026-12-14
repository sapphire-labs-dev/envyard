package runner

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

// scenario runs reset, stubs, hooks, the trigger and the checks; it returns the failures.
func (r *Runner) scenario(ctx context.Context, f *flowyard.File, s *flowyard.Scenario, topics, buckets []string, c *Case) []string {
	if err := r.arrange(f, s, topics, buckets, c); err != nil {
		return []string{err.Error()}
	}
	t := newTrial(r, s, c)
	t.trigger()
	if err := t.watch(ctx); err != nil {
		return []string{err.Error()}
	}
	errs := t.results()
	c.Events = r.trace(s, topics, buckets, t.start, t.vars)
	if t.whenErr == nil && t.waiting() > 0 {
		errs = append(errs, fmt.Sprintf("(waited %s; set @timeout('...') to wait longer)", s.Timeout))
	}
	return errs
}

// arrange leaves everything ready for the trigger. Only what happens after it counts.
func (r *Runner) arrange(f *flowyard.File, s *flowyard.Scenario, topics, buckets []string, c *Case) error {
	if s.Reset || r.ResetAll {
		if err := r.Agent.Reset(r.Reset); err != nil {
			return fmt.Errorf("reset: %w", err)
		}
	}
	if err := r.installStubs(slices.Concat(f.BeforeFlow, f.BeforeScenario, s.Mocks)); err != nil {
		return err
	}
	for _, m := range s.Mocks {
		r.progress(c, m.Line, "mock", Passed, "")
	}
	if err := r.hooks("Before Scenario", f.BeforeScenario, s.Timeout); err != nil {
		return fmt.Errorf("Before Scenario failed: %w", err)
	}
	if err := r.Agent.Clear(r.Recorded); err != nil {
		return err
	}
	if len(topics) > 0 {
		if err := r.Agent.Mark(topics); err != nil {
			return err
		}
	}
	for _, b := range r.Brokers {
		if err := r.Agent.MarkBroker(b); err != nil {
			return err
		}
	}
	if len(buckets) > 0 {
		return r.Agent.MarkBuckets(buckets)
	}
	return nil
}

// trial is a scenario from its trigger on.
//
// Positive checks pass as soon as they are seen (up to the timeout). Negative checks fail as soon as the forbidden thing
// is seen; they watch until the positives are done and at least @settle passed.
type trial struct {
	r *Runner
	s *flowyard.Scenario
	c *Case

	start   time.Time
	resp    *agentapi.HTTPResult
	whenErr error

	vars  jsonmatch.Vars
	owner map[string]int // variable -> the Then that captures it: the first one that uses it

	// by the index of the Then
	pending  map[int]string // positive -> last failure
	final    map[int]bool   // those of pending that cannot change: the trigger's response is already known
	watching map[int]bool   // negative
	violated map[int]string // negative -> what happened
}

func newTrial(r *Runner, s *flowyard.Scenario, c *Case) *trial {
	t := &trial{r: r, s: s, c: c, vars: jsonmatch.Vars{}, owner: map[string]int{},
		pending: map[int]string{}, final: map[int]bool{}, watching: map[int]bool{}, violated: map[int]string{}}
	for i, st := range s.Thens {
		if st.Negated {
			t.watching[i] = true
			continue
		}
		t.pending[i] = "not checked"
		for _, v := range st.Vars() {
			if _, ok := t.owner[v]; !ok {
				t.owner[v] = i
			}
		}
	}
	return t
}

// trigger performs the When. If it fails, whatever happened until then is still checked (once) and traced: it tells
// where the flow stopped.
func (t *trial) trigger() {
	t.start = time.Now()
	t.r.progress(t.c, t.s.When.Line, "when", Running, "")
	if t.resp, t.whenErr = t.r.act(*t.s.When, t.s.Timeout); t.whenErr != nil {
		t.resp = nil
		t.r.progress(t.c, t.s.When.Line, "when", Failed, t.whenErr.Error())
	} else {
		t.r.progress(t.c, t.s.When.Line, "when", Passed, "")
	}
	for _, st := range t.s.Thens {
		t.r.progress(t.c, st.Line, "then", Running, "")
	}
}

// waiting is how many checks may still pass.
func (t *trial) waiting() int { return len(t.pending) - len(t.final) }

// watch checks the Then lines until there is nothing to wait for.
func (t *trial) watch(ctx context.Context) error {
	deadline := t.start.Add(t.s.Timeout)
	settle := t.start.Add(min(t.s.Settle, t.s.Timeout))
	for {
		for i := range t.s.Thens {
			if err := t.look(i); err != nil {
				return fmt.Errorf("line %d: %w", t.s.Thens[i].Line, err)
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		now := time.Now()
		if t.whenErr != nil || now.After(deadline) || (t.waiting() == 0 && (len(t.watching) == 0 || now.After(settle))) {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-time.After(t.r.Poll):
		}
	}
}

// look checks a Then once, if there is still something to know about it. Its error fails the scenario at once.
func (t *trial) look(i int) error {
	st := t.s.Thens[i]
	_, open := t.pending[i]
	if !t.watching[i] && (!open || t.final[i]) {
		return nil
	}
	if v, owner := t.missingVar(i); v != "" {
		if !st.Negated {
			t.pending[i] = fmt.Sprintf("not checked: it needs $%s, which line %d did not capture", v, t.s.Thens[owner].Line)
			if t.final[owner] {
				t.final[i] = true // it never will
			}
		}
		return nil
	}
	if t.whenErr != nil && st.Kind == flowyard.HTTPResponds {
		t.pending[i] = fmt.Sprintf("[%s] did not respond", st.Service)
		return nil
	}
	msg, captured, err := t.r.check(st, t.resp, t.vars)
	switch {
	case err != nil && t.whenErr == nil:
		return err
	case err != nil: // the When's error is the one to report
		if st.Negated {
			delete(t.watching, i)
		} else {
			t.pending[i] = err.Error()
		}
	case st.Negated && msg == "": // the forbidden thing happened
		delete(t.watching, i)
		t.violated[i] = violation(st)
		t.r.progress(t.c, st.Line, "then", Failed, t.violated[i])
	case st.Negated:
	case msg == "":
		maps.Copy(t.vars, captured)
		delete(t.pending, i)
		t.r.progress(t.c, st.Line, "then", Passed, "")
	default:
		t.pending[i] = msg
		if st.Kind == flowyard.HTTPResponds {
			t.final[i] = true
		}
	}
	return nil
}

// missingVar returns a variable the Then at index i has to wait for, and the index of the line that captures it.
func (t *trial) missingVar(i int) (string, int) {
	for _, v := range t.s.Thens[i].Vars() {
		if _, ok := t.vars[v]; !ok && t.owner[v] != i {
			return v, t.owner[v]
		}
	}
	return "", 0
}

// results fills the steps of the case and returns the failures.
func (t *trial) results() []string {
	var errs []string
	for _, m := range t.s.Mocks {
		t.c.Steps = append(t.c.Steps, StepResult{Line: m.Line, Text: m.Text, Role: "mock", OK: true})
	}
	when := StepResult{Line: t.s.When.Line, Text: t.s.When.Text, Role: "when", OK: true}
	if t.whenErr != nil {
		when.OK, when.Msg = false, t.whenErr.Error()
		errs = append(errs, fmt.Sprintf("When (line %d): %v", t.s.When.Line, t.whenErr))
	} else if t.resp != nil {
		when.Msg = fmt.Sprintf("answered %d", t.resp.Status)
	}
	t.c.Steps = append(t.c.Steps, when)
	for i, st := range t.s.Thens {
		msg, failed := t.pending[i]
		if st.Negated {
			msg, failed = t.violated[i]
		}
		if failed {
			errs = append(errs, fmt.Sprintf("line %d: %s", st.Line, msg))
		}
		t.c.Steps = append(t.c.Steps, StepResult{Line: st.Line, Text: st.Text, Role: "then", OK: !failed, Msg: msg})
	}
	return errs
}
