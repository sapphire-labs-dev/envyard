// Package infra holds the built-in infrastructure capabilities and the {{output}} templates.
package infra

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

var nonIdent = regexp.MustCompile(`[^A-Za-z0-9_]`)

var templateVar = regexp.MustCompile(`\{\{\s*([A-Za-z0-9_]+)\s*}}`)

// TemplateKeys lists the {{keys}} used in a template.
func TemplateKeys(tpl string) []string {
	var keys []string
	for _, m := range templateVar.FindAllStringSubmatch(tpl, -1) {
		keys = append(keys, m[1])
	}
	return keys
}

// Render substitutes {{keys}}; where describes the template for error messages.
func Render(tpl string, values map[string]string, where string) (string, error) {
	var missing string
	out := templateVar.ReplaceAllStringFunc(tpl, func(s string) string {
		key := templateVar.FindStringSubmatch(s)[1]
		v, ok := values[key]
		if !ok && missing == "" {
			missing = key
		}
		return v
	})
	if missing != "" {
		return "", model.Errorf("%s: unknown output '{{%s}}'. Available: %s",
			where, missing, strings.Join(model.SortedKeys(values), ", "))
	}
	return out, nil
}

// address is what a file uses: {{infra.redis.host}} or {{services.payments.url}}. Anything else between braces is of the
// file itself.
var address = regexp.MustCompile(`\{\{\s*((?:infra|services)\.[A-Za-z0-9_-]+\.[A-Za-z0-9_]+)\s*}}`)

// RenderFile substitutes the addresses in the text of a file.
func RenderFile(text string, values map[string]string, where string) (string, error) {
	missing := ""
	out := address.ReplaceAllStringFunc(text, func(s string) string {
		key := address.FindStringSubmatch(s)[1]
		v, ok := values[key]
		if !ok && missing == "" {
			missing = key
		}
		return v
	})
	if missing != "" {
		return "", model.Errorf("%s: unknown address '{{%s}}'. The service can use what it has in requires: %s",
			where, missing, orNone(strings.Join(model.SortedKeys(values), ", ")))
	}
	return out, nil
}

func orNone(s string) string {
	if s == "" {
		return "nothing"
	}
	return s
}

// Capability is a piece of ephemeral infrastructure.
type Capability interface {
	Name() string
	// OutputNames are the keys usable in env templates.
	OutputNames() []string
	// Outputs are the template values for one consumer; database may be "".
	Outputs(service, database string) map[string]string
	// Resources are the Kubernetes objects to run it; databases are the logical DBs requested.
	Resources(databases []string) []k8s.Object
}

// Language is the instruction that works on a database.
type Language string

// Languages of the databases. AnyLanguage selects all of them.
const (
	AnyLanguage Language = ""
	SQL         Language = "SQL"
	Mongo       Language = "MONGO"
	Crate       Language = "CRATE"
)

// Database is a capability with one logical database per service: the [SQL], [MONGO] or [CRATE] instructions work on it and
// a reset empties it.
type Database interface {
	Capability
	Language() Language
	// URL is the connection URL of a service's database, as the agent uses it.
	URL(service, database string) string
}

var all = map[string]Capability{
	"postgres": postgres{},
	"mysql":    mysql{},
	"mongodb":  mongodb{},
	"cratedb":  cratedb{},
	"consul":   consul{},
	"kafka":    kafka{},
	"rabbitmq": rabbitmq{},
	"sqs":      sqs{},
	"redis":    redis{},
	"s3":       s3{},
}

// Find returns a capability of Envyard by name.
func Find(name string) (Capability, bool) {
	c, ok := all[name]
	return c, ok
}

// In returns a capability that the services of a workspace can ask for: one of Envyard or of the workspace itself.
func In(lw *model.LoadedWorkspace, name string) (Capability, error) {
	spec, ok := lw.Workspace.Infra[name]
	if c, builtin := all[name]; builtin {
		if ok {
			return custom{variant(c, spec.Image), spec}, nil
		}
		return c, nil
	}
	if ok {
		return own{name, lw.Root(), spec}, nil
	}
	return nil, model.Errorf("unknown infra capability '%s' (supported: %s; others go in 'infra' of the workspace)",
		name, strings.Join(append(Names(), model.SortedKeys(lw.Workspace.Infra)...), ", "))
}

// DatabaseOf returns the database of a language that a service requires and its logical name. A service has at most
// one of each (Validate makes sure), so instructions need not say which.
func DatabaseOf(s *model.LoadedService, lang Language) (Database, string, bool) {
	for _, name := range model.SortedKeys(s.Manifest.Requires.Infra) {
		if db, ok := all[name].(Database); ok && db.Language() == lang {
			return db, DatabaseName(s.Name, s.Manifest.Requires.Infra[name].Database), true
		}
	}
	return nil, "", false
}

// DatabaseName is the logical database of a service: the one it asks for, or its own name.
func DatabaseName(service, database string) string {
	if database != "" {
		return database
	}
	return nonIdent.ReplaceAllString(service, "_")
}

// Databases lists the capabilities with databases of a language.
func Databases(lang Language) []string {
	var out []string
	for _, name := range Names() {
		if db, ok := all[name].(Database); ok && (lang == AnyLanguage || db.Language() == lang) {
			out = append(out, name)
		}
	}
	return out
}

// Names lists the supported capabilities.
func Names() []string { return model.SortedKeys(all) }

// ServiceOutputNames are the keys available for requires.services.<x>.env templates.
var ServiceOutputNames = []string{"host", "port", "url"}

// ServiceOutputs are the template values for a service dependency (same whether real or mocked).
func ServiceOutputs(name string, port int) map[string]string {
	return map[string]string{
		"url":  fmt.Sprintf("http://%s:%d", name, port),
		"host": name,
		"port": fmt.Sprint(port),
	}
}

func container(name, image string, port int, env map[string]string, args []string, memory string) k8s.Object {
	c := k8s.Object{
		"name":            name,
		"image":           image,
		"imagePullPolicy": "IfNotPresent",
		"ports":           []any{k8s.Object{"containerPort": port}},
		"readinessProbe":  k8s.Object{"tcpSocket": k8s.Object{"port": port}, "periodSeconds": 3},
		"resources":       k8s.Resources(memory, ""),
	}
	if len(args) > 0 {
		c["args"] = args
	}
	if len(env) > 0 {
		c["env"] = k8s.EnvList(env)
	}
	return c
}
