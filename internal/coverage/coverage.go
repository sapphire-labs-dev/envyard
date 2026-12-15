// Package coverage compares the contracts of the services with what the scenarios declare and with what really happened
// when they ran.
package coverage

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/contract"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

// Point is one thing that a contract has: an answer of an operation, or messages that a service publishes or reads.
type Point struct {
	Service string `json:"service"`
	Kind    string `json:"kind"` // "http", "publishes" or "consumes"
	Name    string `json:"name"` // "GET /orders/{id}", or "kafka orders"
	Status  string `json:"status,omitempty"`
}

// Item is a point and who touches it.
type Item struct {
	Point
	Declared bool `json:"declared"` // a scenario has a line for it
	Observed bool `json:"observed"` // it happened in a run, in a service that ran for real
	// Unknown: it happened, but it is not in the contract.
	Unknown bool `json:"unknown,omitempty"`
}

// Service is the coverage of one service.
type Service struct {
	Name  string `json:"name"`
	Items []Item `json:"items"`
	// Problem is why its contract could not be read.
	Problem string `json:"problem,omitempty"`
}

// Count is how many points of the contract there are, and how many of them were declared and observed.
func (s Service) Count() (all, declared, observed int) {
	for _, i := range s.Items {
		if i.Unknown {
			continue
		}
		all++
		if i.Declared {
			declared++
		}
		if i.Observed {
			observed++
		}
	}
	return all, declared, observed
}

// operation is the name of a call in the contract of a service, or as it was made when it is not there.
func operation(s *model.LoadedService, method, path string, status int) (name, code string, known bool) {
	path, _, _ = strings.Cut(path, "?")
	name, code = method+" "+path, strconv.Itoa(status)
	spec := s.Manifest.OpenAPIPath()
	if spec == "" {
		return name, code, false
	}
	doc, err := contract.LoadOpenAPI(contract.Of(s, spec))
	if err != nil {
		return name, code, false
	}
	op, err := contract.FindOperation(doc, method, path)
	if err != nil {
		return name, code, false
	}
	name = method + " " + op.Template
	codes := op.Statuses()
	for _, c := range []string{code, code[:1] + "XX", "default"} {
		if slices.Contains(codes, c) {
			return name, c, true
		}
	}
	return name, code, false
}

// Observed is what the services that ran for real did in some scenarios.
func Observed(lw *model.LoadedWorkspace, res runner.Result) []Point {
	seen := map[Point]bool{}
	for _, c := range res.Cases {
		real := func(name string) *model.LoadedService {
			if _, ok := res.Versions[c.Flow][name]; !ok {
				return nil
			}
			return lw.Services[name]
		}
		for _, e := range c.Events {
			if e.Stubbed {
				continue
			}
			if e.Kind == "http" {
				if s := real(e.To); s != nil && e.Status > 0 && s.Manifest.OpenAPIPath() != "" {
					name, code, _ := operation(s, e.Method, e.Path, e.Status)
					seen[Point{s.Name, "http", name, code}] = true
				}
				continue
			}
			if e.Topic == "" {
				continue
			}
			at := model.Address{Broker: e.Kind, Name: e.Topic}
			if s := real(e.From); s != nil {
				for _, p := range published(s, at) {
					seen[p] = true
				}
			}
			for name := range res.Versions[c.Flow] {
				if s := lw.Services[name]; s != nil && s.Manifest.Reads(at) {
					seen[Point{name, "consumes", address(at), ""}] = true
				}
			}
		}
	}
	return sorted(seen)
}

func address(a model.Address) string { return a.Broker + " " + a.Name }

// published are the declarations of a service for an address, or the address itself when it has none.
func published(s *model.LoadedService, at model.Address) []Point {
	var out []Point
	for _, e := range s.Manifest.Publishes(at) {
		out = append(out, Point{s.Name, "publishes", address(e.Address()), ""})
	}
	if len(out) == 0 {
		out = append(out, Point{s.Name, "publishes", address(at), ""})
	}
	return out
}

// declared is what the lines of the scenarios are about. A Mock is not: the service does not do it.
func declared(lw *model.LoadedWorkspace, cat *flowyard.Catalog) map[Point]bool {
	out := map[Point]bool{}
	call := func(service, method, path string, status int) {
		if s := lw.Services[service]; s != nil {
			name, code, _ := operation(s, method, path, status)
			out[Point{service, "http", name, code}] = true
		}
	}
	read := func(at model.Address) {
		for _, name := range lw.Names() {
			if lw.Services[name].Manifest.Reads(at) {
				out[Point{name, "consumes", address(at), ""}] = true
			}
		}
	}
	for _, name := range cat.Names() {
		for _, f := range cat.Flows[name].Files {
			for i := range f.Scenarios {
				for _, stage := range f.Scenarios[i].Stages {
					for _, st := range slices.Concat(stage.Setup, stage.Thens) {
						at := model.Address{Broker: st.Broker, Name: st.Topic}
						switch {
						case st.Negated:
						case st.Kind == flowyard.HTTPPoll:
							call(st.Service, st.Method, st.Path, st.Status)
						case st.Kind == flowyard.HTTPResponds && stage.When != nil && stage.When.Kind == flowyard.HTTPRequest:
							call(st.Service, stage.When.Method, stage.When.Path, st.Status)
						case st.Kind == flowyard.MessageInput:
							read(at)
						case st.Kind == flowyard.MessageOutput && lw.Services[st.Service] != nil:
							for _, p := range published(lw.Services[st.Service], at) {
								out[p] = true
							}
							read(at)
						}
					}
					if w := stage.When; w != nil && w.Kind == flowyard.MessageInput {
						read(model.Address{Broker: w.Broker, Name: w.Topic})
					}
				}
			}
		}
	}
	return out
}

// Of is the coverage of every service that has a contract or messages.
func Of(lw *model.LoadedWorkspace, cat *flowyard.Catalog, observed []Point) []Service {
	has := map[Point]bool{}
	for _, p := range observed {
		has[p] = true
	}
	says := declared(lw, cat)
	out := []Service{}
	for _, name := range lw.Names() {
		s := lw.Services[name]
		if s.Manifest.External() { // it never runs here
			continue
		}
		v := Service{Name: name, Items: []Item{}}
		contracted := map[Point]bool{}
		if spec := s.Manifest.OpenAPIPath(); spec != "" {
			if doc, err := contract.LoadOpenAPI(contract.Of(s, spec)); err != nil {
				v.Problem = err.Error()
			} else {
				for path, item := range doc.Paths.Map() {
					for method, op := range item.Operations() {
						for _, code := range (&contract.Operation{Template: path, Op: op}).Statuses() {
							contracted[Point{name, "http", method + " " + path, code}] = true
						}
					}
				}
			}
		}
		for _, e := range s.Manifest.Provides.Events {
			contracted[Point{name, "publishes", address(e.Address()), ""}] = true
		}
		for _, c := range s.Manifest.Consumes {
			contracted[Point{name, "consumes", address(c.Address()), ""}] = true
		}
		all := map[Point]bool{}
		for p := range contracted {
			all[p] = true
		}
		for p := range has {
			if p.Service == name && v.Problem == "" {
				all[p] = true
			}
		}
		for _, p := range sorted(all) {
			v.Items = append(v.Items, Item{Point: p, Declared: says[p], Observed: has[p], Unknown: !contracted[p]})
		}
		if len(v.Items) > 0 || v.Problem != "" {
			out = append(out, v)
		}
	}
	return out
}

func sorted(points map[Point]bool) []Point {
	out := make([]Point, 0, len(points))
	for p := range points {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b Point) int {
		return cmp.Or(cmp.Compare(a.Service, b.Service), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name),
			cmp.Compare(a.Status, b.Status))
	})
	return out
}
