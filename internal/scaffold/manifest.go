// Package scaffold writes the first version of a workspace and of its manifests, from what is already there: the files
// of a service, an image or a docker-compose.yml. What it cannot find out it says, instead of guessing.
package scaffold

import (
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// Todo marks, in a file, what somebody has to fill in.
const Todo = "TODO"

// Manifest is the envyard.yaml of a service, with where each value comes from.
type Manifest struct {
	Kind       string // default: Service
	Name       string
	Repository Found
	Build      Found // jib, dockerfile or a command
	Dockerfile string
	Context    string
	Worker     Found
	Port       Found
	Health     Found
	HealthPort Found
	Memory     string
	Env        map[string]string
	OpenAPI    Found
	Publishes  []Topic
	Consumes   []Topic
	Infra      map[string]*Need
	Services   map[string]map[string]string
	Open       map[string]string // variables with the address of somebody who is not in the workspace
}

// Found is a value and where it was.
type Found struct{ Value, Where string }

// Topic is a topic, or a queue of RabbitMQ or SQS, that a service uses.
type Topic struct {
	Broker   string // default: kafka
	Name     string
	Contract string // "asyncapi: api/asyncapi.yaml"
	Where    string
}

// Need is a piece of infrastructure that a service uses.
type Need struct {
	Where    string
	Database string
	Env      map[string]string
}

func (m *Manifest) need(name, where string) *Need {
	if m.Infra == nil {
		m.Infra = map[string]*Need{}
	}
	if m.Infra[name] == nil {
		m.Infra[name] = &Need{Where: where, Env: map[string]string{}}
	}
	return m.Infra[name]
}

func (m *Manifest) calls(service string, env map[string]string) {
	if m.Services == nil {
		m.Services = map[string]map[string]string{}
	}
	if m.Services[service] == nil {
		m.Services[service] = map[string]string{}
	}
	maps.Copy(m.Services[service], env)
}

// ContractFiles are the files that it names.
func (m *Manifest) ContractFiles() []string {
	var out []string
	add := func(f string) {
		if f != "" && !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	add(m.OpenAPI.Value)
	for _, t := range m.Publishes {
		_, f, _ := strings.Cut(t.Contract, ": ")
		add(f)
	}
	return out
}

// writer makes YAML with comments, which a library would not keep where they help.
type writer struct{ strings.Builder }

func (w *writer) line(indent int, text, comment string) {
	w.WriteString(strings.Repeat("  ", indent) + text)
	if comment != "" {
		w.WriteString("  # " + strings.Join(strings.Fields(comment), " "))
	}
	w.WriteString("\n")
}

func (w *writer) value(indent int, key string, v Found) {
	if v.Value != "" {
		w.line(indent, key+": "+scalar(v.Value), v.Where)
	}
}

func (w *writer) env(indent int, env map[string]string) {
	if len(env) == 0 {
		return
	}
	w.line(indent, "env:", "")
	for _, k := range slices.Sorted(maps.Keys(env)) {
		w.line(indent+1, scalar(k)+": "+text(env[k]), "")
	}
}

var plainText = regexp.MustCompile(`^[A-Za-z0-9_./-][A-Za-z0-9_./:@=+-]*$`)

// scalar is a value as YAML, with quotes when it needs them.
func scalar(s string) string {
	var back any
	if plainText.MatchString(s) && !strings.HasSuffix(s, ":") && yaml.Unmarshal([]byte(s), &back) == nil {
		switch back.(type) {
		case string, int:
			return s
		}
	}
	return quoted(s)
}

// text is a value that has to be a text: "8080", with its quotes.
func text(s string) string {
	if out := scalar(s); len(s) > 0 && (s[0] < '0' || s[0] > '9') && s[0] != '-' {
		return out
	}
	return quoted(s)
}

func quoted(s string) string {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimSpace(b.String())
}

// Text is the file.
func (m *Manifest) Text() string {
	w := &writer{}
	kind := m.Kind
	if kind == "" {
		kind = "Service"
	}
	w.line(0, "apiVersion: envyard.io/v1alpha1", "")
	w.line(0, "kind: "+kind, "")
	w.line(0, "name: "+m.Name, "")
	m.image(w)
	w.line(0, "", "")
	if m.Worker.Value != "" {
		w.line(0, "worker: true", m.Worker.Where)
	}
	w.value(0, "port", m.Port)
	w.value(0, "health", m.Health)
	w.value(0, "healthPort", m.HealthPort)
	if m.Memory != "" {
		w.line(0, "resources: { memory: "+m.Memory+" }", "")
	}
	if len(m.Env) > 0 {
		w.line(0, "", "")
		w.env(0, m.Env)
	}
	m.provides(w)
	m.requires(w)
	return w.String()
}

func (m *Manifest) image(w *writer) {
	if m.Kind == "External" {
		return
	}
	w.line(0, "", "")
	w.line(0, "image:", "")
	if m.Repository.Value != "" {
		w.value(1, "repository", m.Repository)
	} else if m.Build.Value != "" {
		w.line(1, "# repository: ghcr.io/acme/"+m.Name, "its published image, for who does not build it")
	} else {
		w.line(1, "# repository: ghcr.io/acme/"+m.Name, Todo+": its published image")
	}
	switch m.Build.Value {
	case "":
	case "jib":
		w.line(1, "build: { type: jib }", m.Build.Where)
	case "dockerfile":
		w.line(1, "build:", "")
		w.line(2, "type: dockerfile", m.Build.Where)
		w.value(2, "dockerfile", Found{Value: m.Dockerfile})
		w.value(2, "context", Found{Value: m.Context})
	default:
		w.line(1, "build:", "")
		w.line(2, "type: command", "")
		w.value(2, "command", m.Build)
	}
}

func (t Topic) key() string {
	if t.Broker == "" {
		return "topic"
	}
	return t.Broker
}

func (m *Manifest) provides(w *writer) {
	if m.OpenAPI.Value != "" || len(m.Publishes) > 0 {
		w.line(0, "", "")
		w.line(0, "provides:", "")
	}
	if m.OpenAPI.Value != "" {
		w.line(1, "http:", "")
		w.value(2, "openapi", m.OpenAPI)
	}
	if len(m.Publishes) > 0 {
		w.line(1, "events:", "")
		for _, t := range m.Publishes {
			w.line(2, "- "+t.key()+": "+text(t.Name), t.Where)
			if t.Contract != "" {
				w.line(3, t.Contract, "")
			} else {
				w.line(3, "# asyncapi: api/asyncapi.yaml", Todo+": the contract of its messages (or avro, or proto); without one they are not validated")
			}
		}
	}
	if len(m.Consumes) > 0 {
		w.line(0, "", "")
		w.line(0, "consumes:", "")
		for _, t := range m.Consumes {
			w.line(1, "- "+t.key()+": "+text(t.Name), t.Where)
		}
	}
}

func (m *Manifest) requires(w *writer) {
	if len(m.Infra) > 0 || len(m.Services) > 0 {
		w.line(0, "", "")
		w.line(0, "requires:", "")
	}
	if len(m.Infra) > 0 {
		w.line(1, "infra:", "")
		for _, name := range slices.Sorted(maps.Keys(m.Infra)) {
			n := m.Infra[name]
			if n.Database == "" && len(n.Env) == 0 {
				w.line(2, name+": {}", n.Where)
				continue
			}
			w.line(2, name+":", n.Where)
			if n.Database != "" {
				w.line(3, "database: "+text(n.Database), "")
			}
			w.env(3, n.Env)
		}
	}
	if len(m.Services) > 0 {
		w.line(1, "services:", "")
		for _, name := range slices.Sorted(maps.Keys(m.Services)) {
			if len(m.Services[name]) == 0 {
				w.line(2, name+": {}", "")
				continue
			}
			w.line(2, name+":", "")
			w.env(3, m.Services[name])
		}
	}
	if len(m.Open) > 0 {
		w.line(0, "", "")
		w.line(0, "# "+Todo+": these variables have the address of somebody. Put each one in requires.services, under who answers there.", "")
		w.line(0, "# It has to be in the workspace: 'envyard add service' with its folder, or with --external and its OpenAPI.", "")
		for _, k := range slices.Sorted(maps.Keys(m.Open)) {
			w.line(0, fmt.Sprintf("#   <service>: { env: { %s: %s } }", k, scalar(m.Open[k])), "")
		}
	}
}
