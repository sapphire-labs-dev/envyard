package flowyard

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Flow groups every scenario file that shares the same @flow: they share one environment.
type Flow struct {
	Name  string
	Files []*File
}

// Scenarios counts the scenarios across files.
func (fl *Flow) Scenarios() int {
	n := 0
	for _, f := range fl.Files {
		n += len(f.Scenarios)
	}
	return n
}

// Participants is the union (in file order) of the services the scenarios need for real.
func (fl *Flow) Participants() []string {
	var out []string
	for _, f := range fl.Files {
		for _, p := range f.Participants() {
			if !slices.Contains(out, p) {
				out = append(out, p)
			}
		}
	}
	return out
}

// Topics is the union of the topics, queues or exchanges of a broker the scenarios publish to, check or mock.
func (fl *Flow) Topics(broker string) []string {
	var out []string
	for _, f := range fl.Files {
		for _, t := range f.Topics(broker) {
			if !slices.Contains(out, t) {
				out = append(out, t)
			}
		}
	}
	return out
}

// Buckets is the union of the S3 buckets the scenarios write to or check.
func (fl *Flow) Buckets() []string {
	var out []string
	for _, f := range fl.Files {
		steps := slices.Concat(f.BeforeFlow, f.BeforeScenario)
		for _, s := range f.Scenarios {
			if s.When != nil {
				steps = append(steps, *s.When)
			}
			steps = append(steps, s.Thens...)
		}
		for _, st := range steps {
			if st.Bucket != "" && !slices.Contains(out, st.Bucket) {
				out = append(out, st.Bucket)
			}
		}
	}
	return out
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
	return out
}

// Sent is the union of the topics or queues of a broker Envyard itself publishes to in When lines and hooks.
func (fl *Flow) Sent(broker string) []string {
	return fl.topics(func(st Step) string {
		if st.Kind == MessageInput && st.Broker == broker {
			return st.Topic
		}
		return ""
	})
}

// MockedOn are the topics the Kafka mocks listen to.
func (fl *Flow) MockedOn() []string {
	return fl.topics(func(st Step) string {
		if st.Kind == KafkaMock {
			return st.Topic
		}
		return ""
	})
}

// MockedTo are the topics the Kafka mocks answer on.
func (fl *Flow) MockedTo() []string {
	return fl.topics(func(st Step) string {
		if st.Kind == KafkaMock {
			return st.Reply.Topic
		}
		return ""
	})
}

// topics collects what pick returns for the steps Envyard performs (hooks, mocks and triggers).
func (fl *Flow) topics(pick func(Step) string) []string {
	var out []string
	for _, f := range fl.Files {
		steps := slices.Concat(f.BeforeFlow, f.BeforeScenario)
		for _, s := range f.Scenarios {
			steps = append(steps, s.Mocks...)
			if s.When != nil {
				steps = append(steps, *s.When)
			}
		}
		for _, st := range steps {
			if t := pick(st); t != "" && !slices.Contains(out, t) {
				out = append(out, t)
			}
		}
	}
	return out
}

// Entrypoint is the target of the first HTTP trigger: it gets exposed on the host for manual use.
func (fl *Flow) Entrypoint() string {
	for _, f := range fl.Files {
		for _, s := range f.Scenarios {
			if s.When != nil && s.When.Kind == HTTPRequest {
				return s.When.Target
			}
		}
	}
	return ""
}

// Observed lists services whose behavior the scenarios verify (callers of HTTP checks, Kafka publishers).
// Mocking one of them makes its checks impossible.
func (fl *Flow) Observed() []string {
	var out []string
	for _, f := range fl.Files {
		for _, s := range f.Scenarios {
			for _, st := range s.Thens {
				if (st.Kind == HTTPRequest || st.Kind == MessageOutput || st.Kind == S3Output) && !slices.Contains(out, st.Service) {
					out = append(out, st.Service)
				}
			}
		}
	}
	return out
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
