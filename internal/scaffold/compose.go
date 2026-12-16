package scaffold

import (
	"cmp"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Converted is a docker-compose.yml as a workspace.
type Converted struct {
	Services []*ConvertedService
	Images   map[string]string // the image of each infrastructure that has one of its own
	Notes    []string          // what was not converted, and why
}

// ConvertedService is a service of it, and the folder for its manifest, relative to the compose file.
type ConvertedService struct {
	Report
	Dir   string
	Entry Entry
}

type composeFile struct {
	Services map[string]*composeService `yaml:"services"`
}

type composeService struct {
	Image       string   `yaml:"image"`
	Build       any      `yaml:"build"`
	Environment any      `yaml:"environment"`
	EnvFile     any      `yaml:"env_file"`
	Ports       []any    `yaml:"ports"`
	Expose      []any    `yaml:"expose"`
	DependsOn   any      `yaml:"depends_on"`
	Volumes     []any    `yaml:"volumes"`
	Command     any      `yaml:"command"`
	Entrypoint  any      `yaml:"entrypoint"`
	Secrets     []any    `yaml:"secrets"`
	Configs     []any    `yaml:"configs"`
	Extends     any      `yaml:"extends"`
	Profiles    []string `yaml:"profiles"`
	Healthcheck struct {
		Test any `yaml:"test"`
	} `yaml:"healthcheck"`
}

// products are the images that Envyard has an infrastructure for, by the last part of their name.
var products = map[string]string{
	"postgres": "postgres", "postgresql": "postgres", "postgis": "postgres", "pgvector": "postgres", "timescaledb": "postgres",
	"mysql": "mysql", "mysql-server": "mysql", "mariadb": "mysql", "mongo": "mongodb", "mongodb": "mongodb",
	"redis": "redis", "valkey": "redis", "redis-stack": "redis", "redis-stack-server": "redis",
	"kafka": "kafka", "cp-kafka": "kafka", "cp-server": "kafka", "kafka-native": "kafka", "redpanda": "kafka",
	"cp-schema-registry": "kafka", "schema-registry": "kafka",
	"rabbitmq": "rabbitmq", "consul": "consul", "crate": "cratedb", "cratedb": "cratedb",
	"minio": "s3", "rustfs": "s3", "elasticmq": "sqs", "elasticmq-native": "sqs", "localstack": "aws", "localstack-pro": "aws",
}

// tools help people, and no scenario needs them.
var tools = []string{"zookeeper", "cp-zookeeper", "kafka-ui", "akhq", "kafdrop", "cp-enterprise-control-center", "console", "pgadmin4", "adminer",
	"phpmyadmin", "mongo-express", "redisinsight", "redis-commander", "mc", "prometheus", "grafana", "jaeger", "all-in-one", "zipkin", "loki",
	"tempo", "promtail", "opentelemetry-collector", "opentelemetry-collector-contrib", "mailhog", "portainer"}

type compose struct {
	dir   string
	file  composeFile
	env   map[string]string            // what its ${...} are
	vars  map[string]map[string]string // the environment of each service
	infra map[string]string            // what each service is, when it is infrastructure
	out   *Converted
}

// FromCompose converts a docker-compose.yml.
func FromCompose(file string) (*Converted, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	c := &compose{dir: filepath.Dir(file), vars: map[string]map[string]string{}, infra: map[string]string{}, out: &Converted{Images: map[string]string{}}}
	c.env = envFile(filepath.Join(c.dir, ".env"))
	if err := yaml.Unmarshal([]byte(c.fill(string(data))), &c.file); err != nil {
		return nil, model.Errorf("cannot parse %s: %v", file, err)
	}
	if len(c.file.Services) == 0 {
		return nil, model.Errorf("%s has no services", file)
	}
	var names []string // of what is not infrastructure
	for _, name := range slices.Sorted(maps.Keys(c.file.Services)) {
		s := c.file.Services[name]
		if s == nil {
			continue
		}
		c.vars[name] = c.environment(name, s)
		base := path.Base(withoutTag(s.Image))
		switch {
		case s.Build != nil:
			names = append(names, name)
		case slices.Contains(tools, base):
			c.note("%s (%s) was left out: no scenario needs it", name, s.Image)
		case products[base] != "":
			c.isInfra(name, s, products[base])
		default:
			names = append(names, name)
		}
	}
	for _, name := range names {
		if err := c.service(name, names); err != nil {
			return nil, err
		}
	}
	return c.out, nil
}

func (c *compose) note(format string, a ...any) {
	c.out.Notes = append(c.out.Notes, fmt.Sprintf(format, a...))
}

var composeVar = regexp.MustCompile(`\$(?:\$|\{(\w+)(?::?[-?]([^}]*))?\}|([A-Za-z_]\w*))`)

// fill changes the ${VARIABLES} of the file, as docker compose does.
func (c *compose) fill(text string) string {
	return composeVar.ReplaceAllStringFunc(text, func(v string) string {
		if v == "$$" {
			return "$"
		}
		m := composeVar.FindStringSubmatch(v)
		name := m[1] + m[3]
		if x, ok := c.env[name]; ok {
			return x
		}
		if strings.Contains(v, "?") {
			return ""
		}
		return m[2]
	})
}

func envFile(file string) map[string]string {
	out := map[string]string{}
	data, err := os.ReadFile(file)
	if err != nil {
		return out
	}
	for l := range strings.Lines(string(data)) {
		k, v, ok := strings.Cut(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(l), "export ")), "=")
		if ok && !strings.HasPrefix(k, "#") {
			out[strings.TrimSpace(k)] = strings.Trim(strings.TrimSpace(v), `"'`)
		}
	}
	return out
}

// list reads what compose accepts as a text, a list of texts, or a map.
func list(v any) []string {
	switch v := v.(type) {
	case nil:
		return nil
	case []any:
		var out []string
		for _, x := range v {
			if m, ok := x.(map[string]any); ok { // env_file: [{ path: ... }], ports: [{ target: 80 }]
				x = cmp.Or(m["path"], m["target"], m["source"])
			}
			out = append(out, fmt.Sprint(x))
		}
		return out
	case map[string]any:
		return slices.Sorted(maps.Keys(v))
	}
	return []string{fmt.Sprint(v)}
}

func (c *compose) environment(name string, s *composeService) map[string]string {
	out := map[string]string{}
	for _, f := range list(s.EnvFile) {
		file := filepath.Join(c.dir, filepath.FromSlash(f))
		if _, err := os.Stat(file); err != nil {
			c.note("%s: %s is not there, so its variables are missing", name, f)
		}
		maps.Copy(out, envFile(file))
	}
	if m, ok := s.Environment.(map[string]any); ok {
		for k, v := range m {
			if v != nil {
				out[k] = fmt.Sprint(v)
			}
		}
		return out
	}
	for _, l := range list(s.Environment) {
		if k, v, ok := strings.Cut(l, "="); ok {
			out[k] = v
		}
	}
	return out
}

func (c *compose) isInfra(name string, s *composeService, kind string) {
	c.infra[name] = kind
	base, tag := withoutTag(s.Image), strings.TrimPrefix(s.Image, withoutTag(s.Image)+":")
	switch {
	case kind == "kafka":
		if path.Base(base) != "redpanda" && !strings.Contains(base, "registry") {
			c.note("%s runs on Redpanda, which is Kafka for the services; to have Kafka itself: infra: { kafka: { image: apache/kafka:3.9.1 } }", name)
		}
	case slices.Contains([]string{"s3", "sqs", "aws"}, kind):
		c.note("%s is replaced by the S3 (RustFS) and the SQS (ElasticMQ) of Envyard, only for who uses them", name)
	case strings.Contains(base, "bitnami") || path.Base(base) == "redis-stack":
		c.note("%s: %s is started in a way of its own, so the image that Envyard has is used", name, s.Image)
	case tag != s.Image && tag != "latest" && tag != "":
		c.out.Images[kind] = s.Image
	}
	for _, v := range list(anyList(s.Volumes)) {
		if from, to, _ := strings.Cut(v, ":"); strings.Contains(to, "initdb.d") {
			c.note("%s runs %s when it starts: copy it to the service that owns the database and write it in requires.infra.%s.scripts", name, from, kind)
		}
	}
}

func anyList(l []any) any {
	if l == nil {
		return nil
	}
	return l
}

var healthURL = regexp.MustCompile(`https?://(?:localhost|127\.0\.0\.1|0\.0\.0\.0)(?::(\d+))?(/[^\s"'|;\]]*)`)

func (c *compose) service(name string, names []string) error {
	s := c.file.Services[name]
	out := &ConvertedService{Dir: "services/" + Name(name)}
	if s.Build == nil {
		out.Manifest = &Manifest{Env: map[string]string{}, Repository: Found{Value: withoutTag(s.Image)}, Memory: "512Mi"}
		if tag := strings.TrimPrefix(s.Image, withoutTag(s.Image)+":"); tag != s.Image && tag != "latest" {
			out.Entry.Version = tag
		}
		out.note("it runs its published image; if it is yours, 'envyard add service <folder>' finds more. If no scenario looks at its calls (an identity server, for example), it can be in infra of the workspace")
	} else if err := c.built(name, names, out); err != nil {
		return err
	}
	m := out.Manifest
	m.Name = Name(name)
	if m.Name != name {
		out.note("in the compose file it is '" + name + "'")
	}
	c.ports(name, m)
	found := m.Infra
	m.Infra = map[string]*Need{}
	c.settings(name, names, m, &out.Report)
	for _, d := range list(s.DependsOn) {
		switch kind := c.infra[d]; {
		case kind == "aws":
		case kind != "" && found[kind] == nil:
			m.need(kind, "depends_on")
		case slices.Contains(names, d):
			m.calls(Name(d), nil)
		}
	}
	for kind, n := range found { // what the code says, when the compose file does not
		if m.Infra[kind] == nil {
			m.Infra[kind] = n
		} else if len(m.Infra[kind].Env) == 0 {
			m.Infra[kind].Env = n.Env
		}
	}
	for _, f := range []struct {
		name string
		has  bool
	}{{"volumes", len(s.Volumes) > 0}, {"command", s.Command != nil}, {"entrypoint", s.Entrypoint != nil}, {"secrets", len(s.Secrets) > 0},
		{"configs", len(s.Configs) > 0}, {"extends", s.Extends != nil}, {"profiles", len(s.Profiles) > 0}} {
		if f.has {
			out.note("'" + f.name + "' of the compose file was not converted")
		}
	}
	out.Entry.Path = out.Dir
	c.out.Services = append(c.out.Services, out)
	return nil
}

// built is a service with its sources.
func (c *compose) built(name string, names []string, out *ConvertedService) error {
	folder := func(n string) (context, dockerfile string) {
		switch b := c.file.Services[n].Build.(type) {
		case nil:
			return "", ""
		case map[string]any:
			context = fmt.Sprint(cmp.Or(b["context"], any(".")))
			if f, ok := b["dockerfile"]; ok {
				dockerfile = filepath.ToSlash(fmt.Sprint(f))
			}
		default:
			context = fmt.Sprint(b)
		}
		return path.Clean(filepath.ToSlash(context)), dockerfile
	}
	context, dockerfile := folder(name)
	dir := filepath.Join(c.dir, filepath.FromSlash(context))
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		return model.Errorf("%s: the folder of its build is not there: %s", name, context)
	}
	var others []string
	for _, n := range names {
		if n != name {
			others = append(others, Name(n))
		}
	}
	shared := slices.ContainsFunc(names, func(n string) bool { f, _ := folder(n); return n != name && f == context })
	if sub := path.Dir(dockerfile); shared && sub != "." && !strings.HasPrefix(sub, "..") { // a monorepo: each one has its folder
		out.Report = *Detect(filepath.Join(dir, filepath.FromSlash(sub)), others)
		out.Dir = path.Join(context, sub)
		if out.Manifest.Build.Value != "jib" {
			up := strings.TrimSuffix(strings.Repeat("../", strings.Count(sub, "/")+1), "/")
			out.Manifest.Build, out.Manifest.Dockerfile, out.Manifest.Context = Found{"dockerfile", ""}, path.Base(dockerfile), up
		}
		return nil
	}
	if context == "." || shared {
		out.note("its files are in the folder of the workspace, or shared with another service: the manifest is in " + out.Dir + ", and builds from there")
		out.Report = Report{Manifest: Detect(dir, others).Manifest, Notes: out.Notes}
		up, err := filepath.Rel(filepath.Join(c.dir, filepath.FromSlash(out.Dir)), dir)
		if err != nil {
			return err
		}
		up = filepath.ToSlash(up)
		out.Manifest.Build = Found{"dockerfile", ""}
		out.Manifest.Dockerfile, out.Manifest.Context = path.Join(up, cmp.Or(dockerfile, "Dockerfile")), up
		if f := out.Manifest.OpenAPI.Value; f != "" {
			out.Manifest.OpenAPI.Value = path.Join(up, f)
		}
		for i, t := range out.Manifest.Publishes {
			if k, f, ok := strings.Cut(t.Contract, ": "); ok {
				out.Manifest.Publishes[i].Contract = k + ": " + path.Join(up, f)
			}
		}
		return nil
	}
	out.Report, out.Dir = *Detect(dir, others), context
	if dockerfile != "" && out.Manifest.Build.Value != "jib" {
		out.Manifest.Build, out.Manifest.Dockerfile = Found{"dockerfile", "the compose file"}, dockerfile
	}
	return nil
}

// ports finds the port in the container: "8081:8080", "127.0.0.1:8081:8080/tcp" or "8080".
func (c *compose) ports(name string, m *Manifest) {
	s := c.file.Services[name]
	for _, p := range append(list(anyList(s.Ports)), list(anyList(s.Expose))...) {
		p, _, _ = strings.Cut(p[strings.LastIndex(p, ":")+1:], "/")
		if n, err := strconv.Atoi(p); err == nil && (m.Port.Value == "" || strings.Contains(m.Port.Where, Todo)) && m.Worker.Value == "" {
			m.Port = Found{strconv.Itoa(n), "the compose file"}
		}
	}
	if m.Port.Value == "" && m.Worker.Value == "" {
		m.Port = Found{"8080", Todo + ": its HTTP port was not found (worker: true, in place of it, if it has none)"}
	}
	if h := healthURL.FindStringSubmatch(strings.Join(list(s.Healthcheck.Test), " ")); h != nil && m.Health.Value == "" && m.Worker.Value == "" {
		m.Health = Found{h[2], "healthcheck of the compose file"}
		if h[1] != "" && h[1] != m.Port.Value {
			m.HealthPort = Found{h[1], ""}
		}
	}
}

// settings puts each variable where it belongs: with the infrastructure or the service that it is about, or in env.
func (c *compose) settings(name string, names []string, m *Manifest, r *Report) {
	vars := c.vars[name]
	hosts := map[string]string{} // the prefix of the variables with only a host, and what is there
	var rest []string
	for _, k := range slices.Sorted(maps.Keys(vars)) {
		v := vars[k]
		host := c.hostIn(v)
		switch {
		case host == "":
			rest = append(rest, k)
		case c.infra[host] != "":
			c.onInfra(m, r, host, k, v)
			if v == host {
				hosts[strings.TrimSuffix(squash(k), "host")] = c.infra[host]
			}
		case slices.Contains(names, host):
			m.calls(Name(host), map[string]string{k: serviceValue(host, v)})
		default:
			m.Env[k] = v
			r.note(k + " is the address of " + host + ", which was left out")
		}
		delete(m.Open, k)
	}
	for _, k := range rest {
		kind, output := c.credential(k, vars[k], m)
		for prefix, at := range hosts {
			if kind == "" && squash(k) == prefix+"port" {
				kind, output = at, "{{port}}"
			}
		}
		if kind != "" {
			m.Infra[kind].Env[k] = output
		} else {
			m.Env[k] = vars[k]
		}
	}
}

var hostIn = regexp.MustCompile(`(?:^|//|@|,)([A-Za-z][\w-]*)(?::\d+|[/?,]|$)`)

// hostIn is the service of the file that a value has the address of.
func (c *compose) hostIn(v string) string {
	for _, m := range hostIn.FindAllStringSubmatch(v, -1) {
		if _, ok := c.file.Services[m[1]]; ok {
			return m[1]
		}
	}
	return ""
}

func serviceValue(host, v string) string {
	if strings.HasPrefix(v, "http://") || strings.HasPrefix(v, "https://") {
		return onService(v)
	}
	if v == host {
		return "{{host}}"
	}
	return regexp.MustCompile(`\b`+regexp.QuoteMeta(host)+`(:\d+)?`).ReplaceAllStringFunc(v, func(at string) string {
		if strings.Contains(at, ":") {
			return "{{host}}:{{port}}"
		}
		return "{{host}}"
	})
}

func (c *compose) onInfra(m *Manifest, r *Report, host, k, v string) {
	kind := c.infra[host]
	if kind == "aws" {
		switch q := strings.ToUpper(k + " " + v); {
		case strings.Contains(q, "SQS") || strings.Contains(q, "QUEUE"):
			kind = "sqs"
		case strings.Contains(q, "S3") || strings.Contains(q, "BUCKET"):
			kind = "s3"
		default:
			m.Env[k] = v
			r.note(k + " is the address of " + host + ": move it to requires.infra.s3.env or requires.infra.sqs.env, as {{url}}")
			return
		}
	}
	n := m.need(kind, "the compose file")
	u, err := url.Parse(strings.TrimPrefix(v, "jdbc:"))
	if err == nil && u.Host != "" && len(u.Path) > 1 && slices.Contains([]string{"postgres", "mysql", "mongodb", "cratedb"}, kind) {
		n.Database = cmp.Or(n.Database, strings.TrimPrefix(u.Path, "/"))
	}
	switch {
	case strings.HasPrefix(v, "jdbc:"):
		n.Env[k] = "{{jdbcUrl}}"
		if err == nil && u.RawQuery != "" && kind == "postgres" {
			n.Env[k] += "?" + u.RawQuery
		}
	case kind == "kafka" && strings.Contains(v, "://") && strings.HasPrefix(v, "http"):
		n.Env[k] = "{{schemaRegistryUrl}}"
	case kind == "kafka" && strings.Contains(v, ":"):
		n.Env[k] = "{{bootstrapServers}}"
	case strings.HasPrefix(v, "r2dbc:"):
		n.Env[k] = "r2dbc:postgresql://{{host}}:{{port}}/{{database}}"
	case strings.Contains(v, "://") && !strings.Contains(v, ","):
		n.Env[k] = "{{url}}"
	default:
		n.Env[k] = serviceValue(host, v)
	}
}

// credential finds what a variable without an address is of the infrastructure that the service uses.
func (c *compose) credential(k, v string, m *Manifest) (kind, output string) {
	key := strings.ToUpper(k)
	for _, name := range slices.Sorted(maps.Keys(c.infra)) {
		kind := c.infra[name]
		if m.Infra[kind] == nil || v == "" {
			continue
		}
		for ik, iv := range c.vars[name] {
			ik = strings.ToUpper(ik)
			if iv != v {
				continue
			}
			switch {
			case strings.Contains(ik, "PASS") && strings.Contains(key, "PASS"):
				return kind, "{{password}}"
			case strings.Contains(ik, "USER") && strings.Contains(key, "USER"):
				return kind, "{{username}}"
			case (strings.HasSuffix(ik, "_DB") || strings.HasSuffix(ik, "DATABASE")) && (strings.Contains(key, "DB") || strings.Contains(key, "DATABASE")):
				m.Infra[kind].Database = v
				return kind, "{{database}}"
			}
		}
	}
	return "", ""
}
