// Package runner executes .flowyard scenarios against a deployed flow through the in-cluster agent.
package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/contract"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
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
	Reset(agentapi.ResetRequest) error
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
	Poll     time.Duration         // between checks; default 500ms
	Progress func(Progress)        // optional: told about each scenario and line as the run goes

	stubbed map[string]bool // services whose proxy currently has stubs
	mocking bool            // there are Kafka mocks listening
}

// Status is the state of a scenario or a line while the flow runs.
type Status string

// Statuses reported through Runner.Progress.
const (
	Running Status = "running"
	Passed  Status = "passed"
	Failed  Status = "failed"
	// Cancelled is neither: the run ended before it was known.
	Cancelled Status = "cancelled"
)

// Progress is a live update: a scenario (Line 0, Role "scenario") or one of its lines changed status.
type Progress struct {
	Flow, File, Scenario string
	Line                 int
	Role                 string // "scenario", "mock", "when", "then"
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
	Duration         time.Duration
	Failures         []string
	Steps            []StepResult // Mock, When and Then lines, in file order
	Events           []Event      // what happened after the trigger, in time order
}

// Hide changes every text of the case that came from the services.
func (c *Case) Hide(hide func(string) string) {
	for i := range c.Failures {
		c.Failures[i] = hide(c.Failures[i])
	}
	for i := range c.Steps {
		c.Steps[i].Msg = hide(c.Steps[i].Msg)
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
}

// Add merges another result.
func (r *Result) Add(o Result) {
	r.Passed += o.Passed
	r.Failed += o.Failed
	r.Cases = append(r.Cases, o.Cases...)
}

// RunFlow executes every scenario of the flow; hooks of a file apply to that file's scenarios. When ctx ends, the
// scenario that runs and those after it are not in the result.
func (r *Runner) RunFlow(ctx context.Context, fl *flowyard.Flow) Result {
	if r.Poll == 0 {
		r.Poll = 500 * time.Millisecond
	}
	r.stubbed = map[string]bool{}
	var res Result
	topics, buckets := fl.Topics(model.Kafka), fl.Buckets()
	var rawErr error
	if len(topics) > 0 {
		rawErr = r.rawTopics(topics)
	}
	for _, f := range fl.Files {
		fmt.Fprintf(r.Out, "\n%s\n", f.Path)
		hookErr := rawErr
		if hookErr == nil {
			hookErr = r.installStubs(f.BeforeFlow)
		}
		if hookErr == nil {
			hookErr = r.hooks("Before Flow", f.BeforeFlow, f.Timeout)
		}
		for i := range f.Scenarios {
			if ctx.Err() != nil {
				return res
			}
			s := &f.Scenarios[i]
			start := time.Now()
			c := Case{Flow: fl.Name, File: f.Path, Name: s.Name, Line: s.Line}
			r.progress(&c, 0, "scenario", Running, "")
			if hookErr != nil {
				c.Failures = []string{"Before Flow failed: " + hookErr.Error()}
			} else {
				c.Failures = r.scenario(ctx, f, s, topics, buckets, &c)
			}
			if ctx.Err() != nil { // its failures only say so
				r.progress(&c, 0, "scenario", Cancelled, "")
				fmt.Fprintf(r.Out, "  CANCELLED  %s\n", s.Name)
				return res
			}
			c.Duration = time.Since(start)
			errs := c.Failures
			for _, st := range c.Steps {
				r.progress(&c, st.Line, st.Role, statusOf(st.OK), st.Msg)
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
		}
	}
	r.RemoveStubs(r.Agent)
	return res
}

// RemoveStubs leaves no Mock answers behind for whoever uses the environment next. RunFlow does it, unless its context
// ends: then it takes an agent that can still be asked.
func (r *Runner) RemoveStubs(agent Agent) {
	r.Agent = agent
	_ = r.installStubs(nil)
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

// installStubs replaces the stubs of every proxy (grouped by service) and the Kafka mocks with the Mock lines given.
func (r *Runner) installStubs(steps []flowyard.Step) error {
	var mocks []agentapi.KafkaMock
	want := map[string][]agentapi.Stub{}
	for _, st := range steps {
		if st.Kind == flowyard.KafkaMock {
			m := agentapi.KafkaMock{Topic: st.Topic, Headers: st.Headers, ReplyTopic: st.Reply.Topic, ReplyHeaders: st.Reply.Headers}
			if st.HasBody {
				m.Match, _ = json.Marshal(st.Body)
			}
			m.Reply, _ = json.Marshal(st.Reply.Body)
			var err error
			if m.ReplySchema, err = r.schema(st.Reply.Topic); err != nil {
				return err
			}
			mocks = append(mocks, m)
			continue
		}
		if st.Kind != flowyard.HTTPMock {
			continue
		}
		stub := agentapi.Stub{Method: st.Method, Path: st.Path, Status: st.Status, Headers: st.Headers}
		if st.HasBody {
			stub.Body, _ = json.Marshal(st.Body)
		}
		want[st.Service] = append(want[st.Service], stub)
	}
	for svc := range r.stubbed {
		if _, ok := want[svc]; !ok {
			want[svc] = nil // remove the previous scenario's stubs
		}
	}
	for _, svc := range model.SortedKeys(want) {
		if len(want[svc]) > 0 && !slices.Contains(r.Recorded, svc) {
			return fmt.Errorf("Mock [%s]: the service is not deployed in this flow (no service of the flow calls it)", svc)
		}
		if err := r.Agent.Stubs(svc, want[svc]); err != nil {
			return fmt.Errorf("Mock [%s]: %v", svc, err)
		}
		if len(want[svc]) > 0 {
			r.stubbed[svc] = true
		} else {
			delete(r.stubbed, svc)
		}
	}
	if len(mocks) > 0 || r.mocking {
		if err := r.Agent.KafkaMocks(mocks); err != nil {
			return fmt.Errorf("Mock on Kafka: %v", err)
		}
		r.mocking = len(mocks) > 0
	}
	return nil
}

func (r *Runner) hooks(name string, steps []flowyard.Step, timeout time.Duration) error {
	for _, st := range steps {
		if st.IsMock() {
			continue // installed before the hooks run
		}
		res, err := r.act(st, timeout)
		if err != nil {
			return fmt.Errorf("%s line %d: %v", name, st.Line, err)
		}
		if res != nil && res.Status >= 400 {
			return fmt.Errorf("%s line %d: %s %s answered %d: %s", name, st.Line, st.Method, st.Path, res.Status, short(res.Body))
		}
	}
	return nil
}

func (r *Runner) schema(topic string) (*agentapi.Schema, error) { return SchemaOf(r.LW, topic) }

// SchemaOf is what messages of a topic are encoded with, or nil when they are JSON.
func SchemaOf(lw *model.LoadedWorkspace, topic string) (*agentapi.Schema, error) {
	s, evs := lw.Publisher(model.Address{Broker: model.Kafka, Name: topic})
	if s == nil {
		return nil, nil
	}
	ev := evs[0]
	raw := ev.Registry != nil && !*ev.Registry
	switch {
	case ev.Avro != "":
		text, err := contract.AvroText(contract.Of(s, ev.Avro))
		return &agentapi.Schema{Type: agentapi.Avro, Text: text, Raw: raw}, err
	case ev.Proto != "":
		files, err := contract.ProtoFiles(contract.Of(s, ev.Proto))
		if err != nil {
			return nil, err
		}
		last := len(files) - 1
		out := &agentapi.Schema{Type: agentapi.Protobuf, Text: files[last].Text, Imports: files[last].Imports, Message: ev.Message, Raw: raw}
		for _, f := range files[:last] {
			out.Files = append(out.Files, agentapi.SchemaFile(f))
		}
		return out, nil
	}
	return nil, nil
}

// rawTopics tells the agent how to read the topics without a registry.
func (r *Runner) rawTopics(topics []string) error {
	raw := map[string]agentapi.Schema{}
	for _, t := range topics {
		s, err := r.schema(t)
		if err != nil {
			return err
		}
		if s != nil && s.Raw {
			raw[t] = *s
		}
	}
	return r.Agent.RawTopics(raw)
}

// databaseURL is the connection URL of a service's database.
func (r *Runner) databaseURL(service string, lang infra.Language) (string, error) {
	svc, err := r.LW.Service(service)
	if err != nil {
		return "", err
	}
	db, name, ok := infra.DatabaseOf(svc, lang)
	if !ok {
		return "", fmt.Errorf("[%s] has no database", service)
	}
	return db.URL(service, name), nil
}

// act performs an action (HTTP call, Kafka publish or database statement) through the agent. An HTTP call waits for
// its response as long as the checks do, but never less than the default.
func (r *Runner) act(st flowyard.Step, timeout time.Duration) (*agentapi.HTTPResult, error) {
	switch st.Kind {
	case flowyard.HTTPRequest:
		svc, err := r.LW.Service(st.Target)
		if err != nil {
			return nil, err
		}
		a := agentapi.HTTPAction{Service: st.Target, Port: svc.Manifest.Port, Method: st.Method, Path: st.Path, Headers: st.Headers,
			TimeoutMS: max(timeout, agentapi.DefaultHTTPTimeout).Milliseconds()}
		if st.HasBody {
			b, _ := json.Marshal(st.Body)
			a.Body = b
		}
		res, err := r.Agent.HTTP(a)
		return &res, err
	case flowyard.MessageInput:
		b, _ := json.Marshal(st.Body)
		if st.Broker != model.Kafka {
			return nil, r.Agent.Send(st.Broker, agentapi.ProduceAction{Topic: st.Topic, Headers: st.Headers, Value: b})
		}
		schema, err := r.schema(st.Topic)
		if err != nil {
			return nil, err
		}
		return nil, r.Agent.Produce(agentapi.ProduceAction{Topic: st.Topic, Headers: st.Headers, Value: b, Schema: schema})
	case flowyard.S3Input:
		if st.File != "" {
			return nil, r.Agent.PutFile(agentapi.PutObject{Bucket: st.Bucket, Key: st.Key,
				ContentType: agentapi.ContentTypeOf(st.File), Headers: st.Headers}, st.File)
		}
		text, contentType := agentapi.ObjectText(st.Body)
		return nil, r.Agent.PutObject(agentapi.PutObject{Bucket: st.Bucket, Key: st.Key, Body: text,
			ContentType: contentType, Headers: st.Headers})
	case flowyard.MongoExec:
		url, err := r.databaseURL(st.Service, infra.Mongo)
		if err != nil {
			return nil, err
		}
		_, err = r.Agent.Mongo(agentapi.MongoRequest{URL: url, Document: st.Document})
		return nil, err
	case flowyard.SQLExec:
		url, err := r.databaseURL(st.Service, st.Language)
		if err != nil {
			return nil, err
		}
		_, err = r.Agent.SQL(agentapi.SQLRequest{URL: url, SQL: st.SQL})
		return nil, err
	}
	return nil, fmt.Errorf("line %d: not an action", st.Line)
}

// scenario runs reset, stubs, hooks, the trigger and the checks; it returns the failures.
func (r *Runner) scenario(ctx context.Context, f *flowyard.File, s *flowyard.Scenario, topics, buckets []string, c *Case) []string {
	if s.Reset || r.ResetAll {
		if err := r.Agent.Reset(r.Reset); err != nil {
			return []string{"reset: " + err.Error()}
		}
	}
	mocks := append(append(append([]flowyard.Step{}, f.BeforeFlow...), f.BeforeScenario...), s.Mocks...)
	if err := r.installStubs(mocks); err != nil {
		return []string{err.Error()}
	}
	for _, m := range s.Mocks {
		r.progress(c, m.Line, "mock", Passed, "")
	}
	if err := r.hooks("Before Scenario", f.BeforeScenario, s.Timeout); err != nil {
		return []string{"Before Scenario failed: " + err.Error()}
	}
	// only what happens after the trigger counts
	if err := r.Agent.Clear(r.Recorded); err != nil {
		return []string{err.Error()}
	}
	if len(topics) > 0 {
		if err := r.Agent.Mark(topics); err != nil {
			return []string{err.Error()}
		}
	}

	for _, b := range r.Brokers {
		if err := r.Agent.MarkBroker(b); err != nil {
			return []string{err.Error()}
		}
	}
	if len(buckets) > 0 {
		if err := r.Agent.MarkBuckets(buckets); err != nil {
			return []string{err.Error()}
		}
	}

	triggered := time.Now()
	r.progress(c, s.When.Line, "when", Running, "")
	resp, whenErr := r.act(*s.When, s.Timeout)
	if whenErr != nil {
		// Whatever happened until then is still checked (once) and traced: it tells where the flow stopped.
		resp = nil
		r.progress(c, s.When.Line, "when", Failed, whenErr.Error())
	} else {
		r.progress(c, s.When.Line, "when", Passed, "")
	}
	for _, st := range s.Thens {
		r.progress(c, st.Line, "then", Running, "")
	}

	// Positive checks pass as soon as they are seen (up to the timeout). Negative checks fail as soon as
	// the forbidden thing is seen; they watch until the positives are done and at least @settle passed.
	pending := map[int]string{} // index of a positive Then -> last failure
	watching := map[int]bool{}  // index of a negative Then
	for i, st := range s.Thens {
		if st.Negated {
			watching[i] = true
		} else {
			pending[i] = "not checked"
		}
	}
	vars := jsonmatch.Vars{}
	owner := map[string]int{} // variable -> the Then that captures it: the first one that uses it
	for i, st := range s.Thens {
		for _, v := range st.Vars() {
			if _, ok := owner[v]; !ok && !st.Negated {
				owner[v] = i
			}
		}
	}
	violated := map[int]string{}
	final := map[int]bool{} // failed checks that cannot change: the trigger's response is already known
	deadline := triggered.Add(s.Timeout)
	settle := triggered.Add(min(s.Settle, s.Timeout))
	for {
		for i := range s.Thens {
			st := s.Thens[i]
			if v, o := missingVar(st, i, vars, owner); v != "" {
				if !st.Negated && !final[i] {
					pending[i] = fmt.Sprintf("not checked: it needs $%s, which line %d did not capture", v, s.Thens[o].Line)
					if final[o] {
						final[i] = true // it never will
					}
				}
				continue
			}
			switch {
			case whenErr != nil && st.Kind == flowyard.HTTPResponds:
				pending[i] = fmt.Sprintf("[%s] did not respond", st.Service)
			case watching[i]:
				msg, _, err := r.check(st, resp, vars)
				if err != nil && whenErr != nil {
					delete(watching, i) // the When's error is the one to report
					continue
				}
				if err != nil {
					return []string{fmt.Sprintf("line %d: %v", st.Line, err)}
				}
				if msg == "" { // the forbidden thing happened
					violated[i] = r.violation(st)
					delete(watching, i)
					r.progress(c, st.Line, "then", Failed, violated[i])
				}
			case pending[i] != "" && !final[i]:
				msg, captured, err := r.check(st, resp, vars)
				if err != nil && whenErr != nil {
					pending[i] = err.Error()
					continue
				}
				if err != nil {
					return []string{fmt.Sprintf("line %d: %v", st.Line, err)}
				}
				if msg == "" {
					maps.Copy(vars, captured)
					delete(pending, i)
					r.progress(c, st.Line, "then", Passed, "")
				} else {
					pending[i] = msg
					if st.Kind == flowyard.HTTPResponds {
						final[i] = true
					}
				}
			}
		}
		now := time.Now()
		waiting := len(pending) - len(final)
		if ctx.Err() != nil {
			return []string{ctx.Err().Error()}
		}
		if whenErr != nil || now.After(deadline) || (waiting == 0 && (len(watching) == 0 || now.After(settle))) {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(r.Poll):
		}
	}

	var errs []string
	for _, m := range s.Mocks {
		c.Steps = append(c.Steps, StepResult{Line: m.Line, Text: m.Text, Role: "mock", OK: true})
	}
	when := StepResult{Line: s.When.Line, Text: s.When.Text, Role: "when", OK: true}
	if whenErr != nil {
		when.OK, when.Msg = false, whenErr.Error()
		errs = append(errs, fmt.Sprintf("When (line %d): %v", s.When.Line, whenErr))
	} else if resp != nil {
		when.Msg = fmt.Sprintf("answered %d", resp.Status)
	}
	c.Steps = append(c.Steps, when)
	for i, st := range s.Thens {
		sr := StepResult{Line: st.Line, Text: st.Text, Role: "then", OK: true}
		if msg, ok := pending[i]; ok {
			errs = append(errs, fmt.Sprintf("line %d: %s", st.Line, msg))
			sr.OK, sr.Msg = false, msg
		}
		if msg, ok := violated[i]; ok {
			errs = append(errs, fmt.Sprintf("line %d: %s", st.Line, msg))
			sr.OK, sr.Msg = false, msg
		}
		c.Steps = append(c.Steps, sr)
	}
	c.Events = r.trace(s, topics, buckets, triggered, vars)
	if whenErr == nil && len(pending) > len(final) {
		errs = append(errs, fmt.Sprintf("(waited %s; set @timeout('...') to wait longer)", s.Timeout))
	}
	return errs
}

// missingVar returns a variable the Then at index i has to wait for, and the index of the line that captures it.
func missingVar(st flowyard.Step, i int, vars jsonmatch.Vars, owner map[string]int) (string, int) {
	for _, v := range st.Vars() {
		if _, ok := vars[v]; !ok && owner[v] != i {
			return v, owner[v]
		}
	}
	return "", 0
}

func (r *Runner) violation(st flowyard.Step) string {
	switch st.Kind {
	case flowyard.HTTPRequest:
		return fmt.Sprintf("[%s] called [%s] with %s %s, but the scenario says it must not", st.Service, st.Target, st.Method, st.Path)
	case flowyard.S3Output:
		return fmt.Sprintf("[%s] wrote (%s/%s), but the scenario says it must not", st.Service, st.Bucket, st.Key)
	default:
		return fmt.Sprintf("[%s] published to (%s), but the scenario says it must not", st.Service, st.Topic)
	}
}

// check evaluates one Then as if it were positive: "" means what it describes happened.
// Then it also returns the variables it captured.
// The error is for infrastructure problems (agent unreachable, bad SQL), which fail the scenario at once.
func (r *Runner) check(st flowyard.Step, resp *agentapi.HTTPResult, vars jsonmatch.Vars) (string, jsonmatch.Vars, error) {
	switch st.Kind {
	case flowyard.HTTPResponds:
		if resp == nil {
			return "the trigger was not an HTTP call", nil, nil
		}
		if resp.Status != st.Status {
			return fmt.Sprintf("[%s] responded %d, expected %d: %s", st.Service, resp.Status, st.Status, short(resp.Body)), nil, nil
		}
		d, captured := diff(st, resp.Headers, resp.Body, "response", vars)
		return d, captured, nil

	case flowyard.HTTPRequest:
		recs, err := r.Agent.Records(st.Target)
		if err != nil {
			return "", nil, err
		}
		var near []string
		for _, rec := range recs {
			if rec.Method != st.Method || !samePath(st.Path, rec.Path) {
				continue
			}
			if rec.Caller != st.Service {
				near = append(near, fmt.Sprintf("%s %s came from [%s], not [%s]", rec.Method, rec.Path, callerName(rec), st.Service))
				continue
			}
			if rec.RequestCut && st.HasBody {
				near = append(near, fmt.Sprintf("%s %s has a body over 1 MB, which cannot be compared; check it without 'with'", rec.Method, rec.Path))
				continue
			}
			d, captured := diff(st, rec.RequestHeaders, rec.RequestBody, "request", vars)
			if d == "" {
				return "", captured, nil
			}
			near = append(near, d)
		}
		msg := fmt.Sprintf("[%s] did not call [%s] with %s %s", st.Service, st.Target, st.Method, st.Path)
		if len(near) > 0 {
			return msg + "; closest:\n" + strings.Join(near, "\n"), nil, nil
		}
		return msg + "; " + seen(recs), nil, nil

	case flowyard.MessageOutput:
		msgs, err := r.messages(st)
		if err != nil {
			return "", nil, err
		}
		var near []string
		for _, m := range msgs {
			if m.Mocked || m.From == agentapi.AgentName {
				continue // Envyard published it, not the service
			}
			if m.From != "" && m.From != st.Service {
				near = append(near, fmt.Sprintf("a message came from [%s], not [%s]", m.From, st.Service))
				continue
			}
			if m.Error != "" && st.HasBody {
				near = append(near, "a message that cannot be read: "+m.Error)
				continue
			}
			d, captured := diff(st, m.Headers, m.Value, "message", vars)
			if d == "" {
				return "", captured, nil
			}
			near = append(near, d)
		}
		msg := fmt.Sprintf("no matching message on (%s)", st.Topic)
		if len(near) == 0 {
			return msg + "; nothing was published after the trigger", nil, nil
		}
		return fmt.Sprintf("%s; %d message(s) seen, closest:\n%s", msg, len(near), near[0]), nil, nil

	case flowyard.S3Output:
		objects, err := r.Agent.Objects(st.Bucket, st.Key)
		if err != nil {
			return "", nil, err
		}
		var near []string
		for _, o := range objects {
			if o.Mine {
				continue // Envyard wrote it, not the service
			}
			if o.Error != "" && st.HasBody {
				near = append(near, o.Key+" cannot be compared: "+o.Error)
				continue
			}
			d, captured := objectDiff(st, o.Headers, o.Body, vars)
			if d == "" {
				return "", captured, nil
			}
			near = append(near, o.Key+" "+d)
		}
		msg := fmt.Sprintf("no matching object on (%s/%s)", st.Bucket, st.Key)
		if len(near) == 0 {
			return msg + "; nothing was written there after the trigger", nil, nil
		}
		return fmt.Sprintf("%s; %d object(s) seen, closest:\n%s", msg, len(near), near[0]), nil, nil

	case flowyard.MongoQuery:
		url, err := r.databaseURL(st.Service, infra.Mongo)
		if err != nil {
			return "", nil, err
		}
		res, err := r.Agent.Mongo(agentapi.MongoRequest{URL: url, Collection: st.Collection,
			Document: jsonmatch.FillText(st.Document, vars)})
		if err != nil {
			return "", nil, err
		}
		d, captured := rowsDiff(st, res.Documents, "document", vars)
		return d, captured, nil

	case flowyard.SQLQuery:
		url, err := r.databaseURL(st.Service, st.Language)
		if err != nil {
			return "", nil, err
		}
		res, err := r.Agent.SQL(agentapi.SQLRequest{URL: url, SQL: st.SQL, Query: true})
		if err != nil {
			return "", nil, err
		}
		d, captured := rowsDiff(st, res.Rows, "row", vars)
		return d, captured, nil
	}
	return "", nil, fmt.Errorf("cannot check this instruction")
}

// messages returns what was published, after the trigger, to the topic or queue of a step.
func (r *Runner) messages(st flowyard.Step) ([]agentapi.Message, error) {
	if st.Broker == model.Kafka {
		return r.Agent.Messages(st.Topic)
	}
	all, err := r.Agent.Sent(st.Broker)
	return slices.DeleteFunc(all, func(m agentapi.Message) bool { return !model.Matches(st.Topic, m.Topic) }), err
}

// rowsDiff compares query rows: [..] must match the rows in order; {..} must match one of them;
// without 'with', at least one row is expected. What is the name of a row.
func rowsDiff[T any](st flowyard.Step, rows []T, what string, vars jsonmatch.Vars) (string, jsonmatch.Vars) {
	if rows == nil {
		rows = []T{}
	}
	b, _ := json.Marshal(rows)
	actual, _ := jsonmatch.Decode(string(b))
	got := short(string(b))
	if !st.HasBody {
		if len(rows) == 0 {
			return "the query returned no " + what + "s", nil
		}
		return "", nil
	}
	if _, one := st.Body.(map[string]any); one {
		for _, row := range actual.([]any) {
			if d, captured := jsonmatch.MatchVars(st.Body, row, vars); len(d) == 0 {
				return "", captured
			}
		}
		return "no " + what + " matches; got " + got, nil
	}
	d, captured := jsonmatch.MatchVars(st.Body, actual, vars)
	if len(d) > 0 {
		return fmt.Sprintf("%ss differ: %s (got %s)", what, strings.Join(d, "; "), got), nil
	}
	return "", captured
}

// diff compares the headers and the JSON of a step with a request, response or message (what).
func diff(st flowyard.Step, headers map[string]string, body, what string, vars jsonmatch.Vars) (string, jsonmatch.Vars) {
	http := st.Kind != flowyard.MessageOutput
	d, captured := jsonmatch.MatchMessage(st.Headers, st.HasBody, st.Body, headers, body, "the body", http, vars)
	if len(d) > 0 {
		return fmt.Sprintf("%s differs: %s (got %s)", what, strings.Join(d, "; "), short(body)), nil
	}
	return "", captured
}

// objectDiff is diff for S3 objects. When the step expects text, the content is compared as text.
func objectDiff(st flowyard.Step, headers map[string]string, body string, vars jsonmatch.Vars) (string, jsonmatch.Vars) {
	content := body
	if _, text := st.Body.(string); text {
		b, _ := json.Marshal(body)
		content = string(b)
	}
	d, captured := jsonmatch.MatchMessage(st.Headers, st.HasBody, st.Body, headers, content, "the content", true, vars)
	if len(d) > 0 {
		return fmt.Sprintf("differs: %s (got %s)", strings.Join(d, "; "), short(body)), nil
	}
	return "", captured
}

func samePath(expected, actual string) bool { return agentapi.PathMatches(expected, actual) }

func callerName(rec agentapi.Record) string {
	if rec.Caller == "" {
		return "unknown " + rec.RemoteIP
	}
	return rec.Caller
}

func seen(recs []agentapi.Record) string {
	if len(recs) == 0 {
		return "it received no requests after the trigger"
	}
	var parts []string
	for _, r := range recs {
		parts = append(parts, fmt.Sprintf("%s %s from [%s]", r.Method, r.Path, callerName(r)))
	}
	return "it received: " + strings.Join(parts, ", ")
}

func short(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 300 {
		return s[:297] + "..."
	}
	return s
}
