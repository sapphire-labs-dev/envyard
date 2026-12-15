package flowyard

import (
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Flow groups every scenario file that shares the same @flow: they share one environment.
type Flow struct {
	Name  string
	Files []*File
}

// TogetherName is the flow that all the others make when they share one environment.
const TogetherName = "together"

// Together is a flow with everything that some flows have.
func Together(flows []*Flow) *Flow {
	out := &Flow{Name: TogetherName}
	for _, fl := range flows {
		out.Files = append(out.Files, fl.Files...)
	}
	return out
}

// Scenarios counts the scenarios across files.
func (fl *Flow) Scenarios() int {
	n := 0
	for _, f := range fl.Files {
		n += len(f.Scenarios)
	}
	return n
}

// collect is what pick returns for the lines of the flow, once each, in file order.
func (fl *Flow) collect(pick func(*Step) []string) []string {
	var out []string
	for _, f := range fl.Files {
		for _, st := range f.steps() {
			for _, v := range pick(st) {
				if v != "" && !slices.Contains(out, v) {
					out = append(out, v)
				}
			}
		}
	}
	return out
}

// Participants are the services the scenarios need for real: every HTTP target and caller, every publisher and whoever
// has a database, an endpoint or a metric that is looked at.
func (fl *Flow) Participants() []string {
	return fl.collect(func(st *Step) []string {
		switch st.Kind {
		case HTTPMock, KafkaMock, Fault:
			return nil
		case HTTPRequest:
			if st.Min == 0 { // "not called" is observed through the proxy, even in front of a mock
				return []string{st.Service}
			}
			return []string{st.Service, st.Target}
		}
		return []string{st.Service}
	})
}

// Topics are the topics, queues or exchanges of a broker the scenarios publish to, check or mock.
func (fl *Flow) Topics(broker string) []string {
	return fl.collect(func(st *Step) []string {
		switch {
		case (st.Kind == MessageInput || st.Kind == MessageOutput) && st.Broker == broker:
			return []string{st.Topic}
		case st.Kind == KafkaMock && broker == model.Kafka:
			return []string{st.Topic, st.Reply.Topic}
		}
		return nil
	})
}

// Buckets are the S3 buckets the scenarios write to or check.
func (fl *Flow) Buckets() []string {
	return fl.collect(func(st *Step) []string { return []string{st.Bucket} })
}

// Uses is the infrastructure that the scenarios use, with the buckets and queues that it has to have.
func (fl *Flow) Uses() map[string][]string {
	out := map[string][]string{}
	for _, broker := range []string{model.Kafka, model.RabbitMQ} { // what they need to have comes from the services
		if len(fl.Topics(broker)) > 0 {
			out[broker] = nil
		}
	}
	if queues := fl.Topics(model.SQS); len(queues) > 0 {
		out[model.SQS] = queues
	}
	if buckets := fl.Buckets(); len(buckets) > 0 {
		out["s3"] = buckets
	}
	if len(fl.collect(func(st *Step) []string { return append(slices.Clone(st.Args), st.RedisKey) })) > 0 {
		out["redis"] = nil
	}
	return out
}

// Sent are the topics or queues of a broker Envyard itself publishes to.
func (fl *Flow) Sent(broker string) []string {
	return fl.collect(func(st *Step) []string {
		if st.Kind == MessageInput && st.Broker == broker {
			return []string{st.Topic}
		}
		return nil
	})
}

// MockedOn are the topics the Kafka mocks listen to.
func (fl *Flow) MockedOn() []string {
	return fl.collect(func(st *Step) []string {
		if st.Kind == KafkaMock {
			return []string{st.Topic}
		}
		return nil
	})
}

// MockedTo are the topics the Kafka mocks answer on.
func (fl *Flow) MockedTo() []string {
	return fl.collect(func(st *Step) []string {
		if st.Kind == KafkaMock {
			return []string{st.Reply.Topic}
		}
		return nil
	})
}

// Entrypoint is the target of the first HTTP trigger: it gets exposed on the host for manual use.
func (fl *Flow) Entrypoint() string {
	for _, f := range fl.Files {
		for _, s := range f.Scenarios {
			for _, stage := range s.Stages {
				if stage.When != nil && stage.When.Kind == HTTPRequest {
					return stage.When.Target
				}
			}
		}
	}
	return ""
}

// Observed lists services whose behavior the scenarios verify: callers, publishers and those with something to look at.
// Mocking one of them makes its checks impossible.
func (fl *Flow) Observed() []string {
	return fl.collect(func(st *Step) []string {
		switch st.Kind {
		case HTTPRequest, MessageOutput, S3Output, Metrics, Restart:
			return []string{st.Service}
		}
		return nil
	})
}

// Origin describes where the flow comes from, for messages.
func (fl *Flow) Origin() string {
	paths := make([]string, len(fl.Files))
	for i, f := range fl.Files {
		paths[i] = f.Path
	}
	return fmt.Sprintf("%s (%d scenario(s))", strings.Join(paths, ", "), fl.Scenarios())
}

// Catalog is every .flowyard found, grouped by flow, plus the diagnostics of parsing and checking.
type Catalog struct {
	Files       []string
	Flows       map[string]*Flow
	Diagnostics []Diagnostic
}

// Names lists the flows, sorted.
func (c *Catalog) Names() []string { return model.SortedKeys(c.Flows) }

// Errors counts error diagnostics (optionally only for one flow's files).
func (c *Catalog) Errors(flow string) []Diagnostic {
	var files map[string]bool
	if flow != "" {
		files = map[string]bool{}
		if fl, ok := c.Flows[flow]; ok {
			for _, f := range fl.Files {
				files[f.Path] = true
			}
		}
	}
	var out []Diagnostic
	for _, d := range c.Diagnostics {
		if !d.Warning && (files == nil || files[d.File]) {
			out = append(out, d)
		}
	}
	return out
}

// Load parses and checks every .flowyard under paths. pathName maps a file path for messages.
func Load(lw *model.LoadedWorkspace, paths []string, pathName func(string) string, flows ...string) (*Catalog, error) {
	files, err := Discover(paths)
	if err != nil {
		return nil, err
	}
	c := &Catalog{Files: files, Flows: map[string]*Flow{}}
	for _, p := range files {
		name := p
		if pathName != nil {
			name = pathName(p)
		}
		f, diags := ParseFile(name)
		if f != nil && !hasErrors(diags) && (len(flows) == 0 || slices.Contains(flows, f.Flow)) {
			diags = append(diags, Check(lw, f)...)
		}
		c.Diagnostics = append(c.Diagnostics, diags...)
		if f == nil || f.Flow == "" {
			continue
		}
		fl, ok := c.Flows[f.Flow]
		if !ok {
			fl = &Flow{Name: f.Flow}
			c.Flows[f.Flow] = fl
		}
		fl.Files = append(fl.Files, f)
	}
	for _, fl := range c.Flows {
		sort.SliceStable(fl.Files, func(i, j int) bool { return fl.Files[i].Path < fl.Files[j].Path })
	}
	return c, nil
}

// Selection says which scenarios to run.
type Selection func(f *File, s *Scenario) bool

// Select finds scenarios by name (* is any text, and the name of one with Examples is all of its rows) or by file:line.
// Without one with that name, a part of it is enough.
func (c *Catalog) Select(patterns []string) (Selection, error) {
	chosen := map[string]bool{}
	id := func(f *File, s *Scenario) string { return f.Path + "\n" + s.Name }
	for _, p := range patterns {
		found := 0
		for _, matches := range []func(*File, int) bool{
			func(f *File, i int) bool { return atLine(f, i, p) || named(f.Scenarios[i].Name, p) },
			func(f *File, i int) bool {
				return strings.Contains(strings.ToLower(f.Scenarios[i].Name), strings.ToLower(p))
			},
		} {
			for _, name := range c.Names() {
				for _, f := range c.Flows[name].Files {
					for i := range f.Scenarios {
						if matches(f, i) {
							chosen[id(f, &f.Scenarios[i])] = true
							found++
						}
					}
				}
			}
			if found > 0 {
				break
			}
		}
		if found == 0 {
			return nil, model.Errorf("no scenario is '%s': use its name, a part of it or file:line (envyard flows lists the files)", p)
		}
	}
	return func(f *File, s *Scenario) bool { return chosen[id(f, s)] }, nil
}

func named(name, pattern string) bool {
	name, pattern = strings.ToLower(name), strings.ToLower(pattern)
	return name == pattern || strings.HasPrefix(name, pattern+" (") || (strings.Contains(pattern, "*") && model.Matches(pattern, name))
}

// atLine says whether "file:line" is inside a scenario, or is its row of Examples.
func atLine(f *File, i int, pattern string) bool {
	cut := strings.LastIndex(pattern, ":")
	if cut < 0 {
		return false
	}
	line, err := strconv.Atoi(pattern[cut+1:])
	file := strings.TrimPrefix(filepath.ToSlash(pattern[:cut]), "./")
	path := filepath.ToSlash(f.Path)
	if err != nil || (path != file && !strings.HasSuffix(path, "/"+file)) {
		return false
	}
	s := f.Scenarios[i]
	if s.Row == line {
		return true
	}
	if slices.ContainsFunc(f.Scenarios, func(o Scenario) bool { return o.Row == line }) {
		return false // only that row
	}
	next := 0 // line of the scenario after this one, in the file
	for _, o := range f.Scenarios {
		if o.Line > s.Line && (next == 0 || o.Line < next) {
			next = o.Line
		}
	}
	return s.Line <= line && (next == 0 || line < next)
}

// Only is the flow with the scenarios of a selection and those that they depend on. It is for running: what the flow
// needs comes from all of it.
func (fl *Flow) Only(sel Selection) *Flow {
	out := &Flow{Name: fl.Name}
	for _, f := range fl.Files {
		need := map[string]bool{}
		for i := len(f.Scenarios) - 1; i >= 0; i-- { // who depends on another comes after it
			if s := &f.Scenarios[i]; need[s.Name] || sel(f, s) {
				need[s.Name] = true
				for _, d := range s.Depends {
					need[d] = true
				}
			}
		}
		c := *f
		c.Scenarios = nil
		for _, s := range f.Scenarios {
			if need[s.Name] {
				c.Scenarios = append(c.Scenarios, s)
			}
		}
		if len(c.Scenarios) > 0 {
			out.Files = append(out.Files, &c)
		}
	}
	return out
}

// Get returns a flow that has no errors, or a user-facing error listing them.
func (c *Catalog) Get(name string) (*Flow, error) {
	fl, ok := c.Flows[name]
	if !ok {
		avail := "none"
		if len(c.Flows) > 0 {
			avail = strings.Join(c.Names(), ", ")
		}
		return nil, model.Errorf("flow '%s' not found in %d %s file(s). Available: %s",
			name, len(c.Files), Extension, avail)
	}
	if errs := c.Errors(name); len(errs) > 0 {
		lines := make([]string, len(errs))
		for i, d := range errs {
			lines[i] = "  " + d.String()
		}
		return nil, model.Errorf("flow '%s' has %d error(s); fix them first (envyard check):\n%s",
			name, len(errs), strings.Join(lines, "\n"))
	}
	return fl, nil
}

func hasErrors(diags []Diagnostic) bool {
	for _, d := range diags {
		if !d.Warning {
			return true
		}
	}
	return false
}
