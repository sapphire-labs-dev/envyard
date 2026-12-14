package flowyard

import (
	"encoding/json"
	"net/url"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/secret"
)

func (f *File) steps() []*Step {
	var out []*Step
	add := func(steps []Step) {
		for i := range steps {
			out = append(out, &steps[i])
		}
	}
	add(f.BeforeFlow)
	add(f.BeforeScenario)
	for i := range f.Scenarios {
		s := &f.Scenarios[i]
		add(s.Mocks)
		if s.When != nil {
			out = append(out, s.When)
		}
		add(s.Thens)
	}
	return out
}

// Secrets are the names of the {{secret.NAME}} that the scenarios use.
func (fl *Flow) Secrets() []string {
	var texts []string
	for _, f := range fl.Files {
		for _, st := range f.steps() {
			texts = append(texts, st.Text)
		}
	}
	return secret.Names(texts...)
}

// WithSecrets is a copy of the flow with the values in its instructions. Their Text, which the reports show, stays as
// it was written.
func (fl *Flow) WithSecrets(v secret.Values) *Flow {
	if len(fl.Secrets()) == 0 {
		return fl
	}
	out := &Flow{Name: fl.Name}
	for _, f := range fl.Files {
		c := *f
		c.BeforeFlow, c.BeforeScenario = cloneSteps(f.BeforeFlow), cloneSteps(f.BeforeScenario)
		c.Scenarios = append([]Scenario(nil), f.Scenarios...)
		for i := range c.Scenarios {
			s := &c.Scenarios[i]
			s.Mocks, s.Thens = cloneSteps(s.Mocks), cloneSteps(s.Thens)
			if s.When != nil {
				when := *s.When
				s.When = &when
			}
		}
		for _, st := range c.steps() {
			st.fill(v)
		}
		out.Files = append(out.Files, &c)
	}
	return out
}

func cloneSteps(s []Step) []Step { return append([]Step(nil), s...) }

// escaped is the values as they go inside something else, such as a URL.
func escaped(v secret.Values, as func(string) string) secret.Values {
	out := secret.Values{}
	for k, s := range v {
		out[k] = as(s)
	}
	return out
}

func (st *Step) fill(v secret.Values) {
	headers := func(h map[string]string) map[string]string {
		if h == nil {
			return nil
		}
		out := map[string]string{}
		for k, s := range h {
			out[k] = v.Fill(s)
		}
		return out
	}
	st.Headers, st.Body = headers(st.Headers), v.FillJSON(st.Body)
	st.Path = escaped(v, func(s string) string { return strings.ReplaceAll(url.QueryEscape(s), "+", "%20") }).Fill(st.Path)
	st.SQL = escaped(v, func(s string) string { return strings.ReplaceAll(s, "'", "''") }).Fill(st.SQL)
	st.Document = escaped(v, func(s string) string {
		b, _ := json.Marshal(s)
		return string(b[1 : len(b)-1])
	}).Fill(st.Document)
	if st.Reply != nil {
		r := *st.Reply
		r.Headers, r.Body = headers(r.Headers), v.FillJSON(r.Body)
		st.Reply = &r
	}
}
