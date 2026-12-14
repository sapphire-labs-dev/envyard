// Package load reads the workspace and service manifests and validates them.
package load

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/fetch"
	"github.com/sapphire-labs-dev/envyard/internal/gitcache"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// ServiceManifest is the file name expected at the root of each service.
const ServiceManifest = "envyard.yaml"

// Options change where service manifests are read from.
type Options struct {
	// Refs checks out another ref of git services: service -> branch, tag or commit.
	Refs map[string]string
	// Paths reads services from a folder instead (a working copy): service -> path relative to the
	// current directory.
	Paths map[string]string
}

// Workspace reads a workspace file and every service manifest it references.
func Workspace(file string) (*model.LoadedWorkspace, error) { return WorkspaceWith(file, Options{}) }

// File reads only the workspace file, without its services: enough for what only needs the cluster.
func File(file string) (*model.LoadedWorkspace, error) {
	abs, err := filepath.Abs(file)
	if err != nil {
		return nil, err
	}
	if st, err := os.Stat(abs); err != nil || st.IsDir() {
		return nil, model.Errorf("workspace file not found: %s (use -w <file> or run from the workspace directory)", abs)
	}
	var ws model.Workspace
	if err := readYAML(abs, "Workspace", &ws); err != nil {
		return nil, err
	}
	ws.ApplyDefaults()
	if ws.Name == "" {
		return nil, model.Errorf("%s: 'name' is required", abs)
	}

	return &model.LoadedWorkspace{File: abs, Workspace: &ws, Services: map[string]*model.LoadedService{}}, nil
}

// WorkspaceWith reads a workspace, cloning git services into .envyard/repos and applying overrides.
func WorkspaceWith(file string, opt Options) (*model.LoadedWorkspace, error) {
	lw, err := File(file)
	if err != nil {
		return nil, err
	}
	ws := lw.Workspace
	for _, k := range append(model.SortedKeys(opt.Refs), model.SortedKeys(opt.Paths)...) {
		if _, ok := ws.Services[k]; !ok {
			return nil, model.Errorf("'%s' is not in the workspace catalog (known: %s)", k, strings.Join(model.SortedKeys(ws.Services), ", "))
		}
	}
	var get func(id string) (string, error)
	if ws.Contracts.Fetch != "" {
		get = func(id string) (string, error) { return fetch.Get(lw.Root(), ws.Contracts, id) }
	}
	for _, name := range model.SortedKeys(ws.Services) {
		ref := ws.Services[name]
		dir, source, fromPath, err := serviceDir(lw, name, ref, opt)
		if err != nil {
			return nil, err
		}
		f := filepath.Join(dir, ServiceManifest)
		var m model.Service
		if err := readYAML(f, "Service", &m); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil, model.Errorf("services.%s: %s not found", name, f)
			}
			return nil, err
		}
		m.ApplyDefaults()
		if m.Name != "" && m.Name != name {
			return nil, model.Errorf("%s: name '%s' does not match catalog key '%s'", f, m.Name, name)
		}
		lw.Services[name] = &model.LoadedService{Name: name, Dir: dir, Manifest: &m, Source: source, FromPath: fromPath, Fetch: get}
	}
	return lw, nil
}

// serviceDir finds the folder of a service: an override path, a git checkout, or a workspace path.
func serviceDir(lw *model.LoadedWorkspace, name string, ref model.ServiceRef, opt Options) (dir, source string, fromPath bool, err error) {
	if p, ok := opt.Paths[name]; ok {
		abs, err := filepath.Abs(p)
		if err != nil {
			return "", "", false, err
		}
		if st, err := os.Stat(abs); err != nil || !st.IsDir() {
			return "", "", false, model.Errorf("--local %s=%s: folder not found", name, p)
		}
		return abs, "local " + p, false, nil
	}
	switch {
	case ref.Path != "" && ref.Repo != "":
		return "", "", false, model.Errorf("services.%s: use either 'path' or 'repo', not both", name)
	case ref.Path != "":
		if r, ok := opt.Refs[name]; ok {
			return "", "", false, model.Errorf("--ref %s=%s: '%s' is a folder of the workspace, not a git repo", name, r, name)
		}
		return filepath.Join(lw.Root(), ref.Path), ref.Path, true, nil
	case ref.Repo != "":
		want := ref.Ref
		if r, ok := opt.Refs[name]; ok {
			want = r
		}
		repos, err := model.WorkDir(lw.Root(), "repos")
		if err != nil {
			return "", "", false, err
		}
		co, err := gitcache.Get(gitcache.Dir(repos, name, want), ref.Repo, want)
		if err != nil {
			return "", "", false, model.Errorf("services.%s: %v", name, err)
		}
		label := want
		if label == "" {
			label = "default branch"
		}
		return filepath.Join(co.Dir, filepath.FromSlash(ref.Dir)), fmt.Sprintf("git %s @ %s (%s)", ref.Repo, label, co.Commit), false, nil
	}
	return "", "", false, model.Errorf("services.%s: 'path' or 'repo' is required", name)
}

func readYAML(file, kind string, out any) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	if err := checkFormat(file, data, kind); err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true) // a typo would be ignored, and the service would run without what it asks for
	if err := dec.Decode(out); err != nil && !errors.Is(err, io.EOF) {
		return model.Errorf("cannot parse %s: %s", file, unknownField.ReplaceAllString(err.Error(), "unknown field '$1'"))
	}
	return nil
}

// checkFormat refuses the files of another version of Envyard, or of another kind. Both may be left out.
func checkFormat(file string, data []byte, kind string) error {
	var head struct {
		APIVersion string `yaml:"apiVersion"`
		Kind       string `yaml:"kind"`
	}
	if yaml.Unmarshal(data, &head) != nil {
		return nil // who reads the rest says what is wrong
	}
	if v := head.APIVersion; v != "" && v != model.APIVersion {
		return model.Errorf("%s: apiVersion '%s' is not supported: this envyard reads %s", file, v, model.APIVersion)
	}
	if k := head.Kind; k != "" && k != kind {
		return model.Errorf("%s: kind is '%s', but a %s is expected here", file, k, kind)
	}
	return nil
}

var unknownField = regexp.MustCompile(`field (\S+) not found in type \S+`)

// Result of a validation: errors block commands, warnings are informative.
type Result struct {
	Errors   []string
	Warnings []string
}

// OK reports whether there are no errors.
func (r Result) OK() bool { return len(r.Errors) == 0 }

// serviceName is a Kubernetes name, short enough for what Envyard adds to it; clusterName is what kind accepts.
var (
	serviceName = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,48}[a-z0-9])?$`)
	clusterName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{0,48}$`)
)

// checkName keeps a service from taking the name of something that Envyard puts in the cluster.
func checkName(name string) error {
	if !serviceName.MatchString(name) {
		return model.Errorf("invalid service name '%s' (up to 50 lowercase letters, digits and '-', starting with a letter)", name)
	}
	if _, ok := infra.Find(name); ok {
		return model.Errorf("'%s' is the name of a piece of infrastructure; choose another for the service", name)
	}
	for _, end := range []string{"-proxy", "-real", "-mock"} {
		if strings.HasSuffix(name, end) {
			return model.Errorf("service name '%s': names that end with %s are reserved", name, end)
		}
	}
	if name == agentapi.AgentName {
		return model.Errorf("service name '%s' is reserved", name)
	}
	return nil
}

func infraName(name string) bool { _, ok := infra.Find(name); return ok }

// imageTag is what registries accept as a tag.
var imageTag = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`)

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

// checkPorts checks the ports of a service other than the main one.
func checkPorts(r *Result, where string, m *model.Service) {
	errf := func(f string, a ...any) { r.Errors = append(r.Errors, where+fmt.Sprintf(f, a...)) }
	if h := m.HealthPort; h < 0 || h > 65535 {
		errf("healthPort must be from 1 to 65535 (got %d)", h)
	}
	seen := map[int]bool{m.Port: true}
	for _, port := range m.MorePorts {
		switch {
		case port < 1 || port > 65535:
			errf("morePorts must be from 1 to 65535 (got %d)", port)
		case port == agentapi.AdminPort:
			errf("morePorts: Envyard uses the port %d", port)
		case seen[port]:
			errf("morePorts: the port %d is there twice", port)
		}
		seen[port] = true
	}
}

// Validate runs static checks over the manifests.
func Validate(lw *model.LoadedWorkspace) Result {
	var r Result
	errf := func(f string, a ...any) { r.Errors = append(r.Errors, fmt.Sprintf(f, a...)) }

	type declared struct {
		service    string
		partitions int
	}
	type keyValue struct {
		service string
		value   []byte
	}
	for _, name := range model.SortedKeys(lw.Workspace.Infra) {
		if err := checkName(name); err != nil && !infraName(name) {
			errf("infra: %v", strings.ReplaceAll(err.Error(), "service name", "name"))
		}
	}
	r.Errors = append(r.Errors, infra.Check(lw)...)
	keys := map[string]keyValue{}       // of Consul -> who first said its value
	inConsul := map[string]string{}     // name in Consul -> service
	partitions := map[string]declared{} // topic -> who first said how many partitions it has

	if c := lw.Workspace.Cluster; !clusterName.MatchString(c.Name) {
		errf("invalid cluster name '%s' (up to 49 lowercase letters, digits, '.' and '-')", c.Name)
	}
	if p := lw.Workspace.Cluster.HostPort; p < 1 || p > 65535 {
		errf("cluster.hostPort must be from 1 to 65535 (got %d)", p)
	}
	if t := lw.Workspace.Defaults.ImageTag; !imageTag.MatchString(t) {
		errf("defaults.imageTag: '%s' is not a valid image tag", t)
	}
	if f := lw.Workspace.Contracts.Fetch; f != "" && (!strings.Contains(f, fetch.ID) || !strings.Contains(f, fetch.File)) {
		errf("contracts.fetch must use %s (which contract) and %s (where to write it)", fetch.ID, fetch.File)
	}
	if lw.Workspace.Contracts.Limit < 0 {
		errf("contracts.limit must be at least 1 (got %d)", lw.Workspace.Contracts.Limit)
	}
	for _, name := range lw.Names() {
		s := lw.Services[name]
		m := s.Manifest
		p := name + ": "

		if err := checkName(name); err != nil {
			errf("%v", err)
		}
		if !m.Worker && (m.Port < 1 || m.Port > 65535) {
			errf("%sport must be from 1 to 65535 (got %d)", p, m.Port)
		}
		checkPorts(&r, p, m)

		if v := lw.Workspace.Services[name].Version; v != "" && !imageTag.MatchString(v) {
			errf("services.%s.version: '%s' is not a valid image tag (letters, digits, '.', '_' and '-'); a branch goes in 'ref'", name, v)
		}

		if n := s.ConsulName(); !m.Worker {
			if !consulName.MatchString(n) {
				errf("%sprovides.consul: invalid name '%s' (letters, digits, '-', '_' and '.')", p, n)
			}
			if other, ok := inConsul[n]; ok {
				errf("%sprovides.consul: '%s' is also the name of %s", p, n, other)
			}
			inConsul[n] = name
		} else if m.Provides.Consul != "" {
			errf("%sprovides.consul: a worker has no port to be found at", p)
		}

		seen := map[model.Address]bool{}
		for _, c := range m.Consumes {
			from := c.Address()
			switch {
			case from.Name == "":
				errf("%sconsumes: one of topic, rabbitmq and sqs is required", p)
				continue
			case count(c.Topic, c.RabbitMQ, c.SQS) > 1:
				errf("%sconsumes[%s]: only one of topic, rabbitmq and sqs", p, from.Name)
			case seen[from]:
				errf("%sconsumes[%s]: listed twice", p, from.Name)
			case c.Partitions < 0:
				errf("%sconsumes[%s].partitions must be at least 1 (got %d)", p, from.Name, c.Partitions)
			case c.Partitions > 0 && from.Broker != model.Kafka:
				errf("%sconsumes[%s].partitions is only for Kafka topics", p, from.Name)
			case c.From != "" && from.Broker != model.RabbitMQ:
				errf("%sconsumes[%s].from is only for RabbitMQ queues", p, from.Name)
			case c.From != "" && !strings.Contains(c.From, "/"):
				errf("%sconsumes[%s].from must be an exchange and a routing key, as in orders/order.created (got '%s')", p, from.Name, c.From)
			case strings.Contains(c.RabbitMQ, "*"):
				errf("%sconsumes[%s]: it is the name of a queue, without *", p, from.Name)
			}
			seen[from] = true
			checkQueue(errf, p+"consumes", c.SQS)
			if _, ok := m.Requires.Infra[from.Broker]; !ok {
				errf("%sconsumes[%s] needs %s in requires.infra", p, from.Name, from.Broker)
			}
			if c.Partitions <= 0 || from.Broker != model.Kafka {
				continue
			}
			if d, ok := partitions[c.Topic]; !ok {
				partitions[c.Topic] = declared{name, c.Partitions}
			} else if d.partitions != c.Partitions {
				errf("%sconsumes[%s].partitions is %d, but %s says %d: a topic has one number of partitions",
					p, c.Topic, c.Partitions, d.service, d.partitions)
			}
		}

		if m.Image == nil || (m.Image.Repository == "" && m.Image.Build == nil) {
			errf("%simage.repository or image.build is required", p)
		}
		if m.Image != nil && m.Image.Build != nil {
			t := m.Image.Build.Type
			if !slices.Contains([]string{"jib", "dockerfile", "command"}, t) {
				errf("%simage.build.type must be jib | dockerfile | command (got '%s')", p, t)
			}
			if t == "command" && m.Image.Build.Command == "" {
				errf("%simage.build.command is required when type is 'command'", p)
			}
		}

		if m.Worker && (m.Port != 0 || m.HealthPort != 0 || len(m.MorePorts) > 0 || m.Health != "" || m.Provides.HTTP != nil || m.Mock.WireMock != "") {
			errf("%sa worker has no HTTP port: remove port, morePorts, health, healthPort, provides.http and mock, or 'worker: true'", p)
		}

		for _, cap := range model.SortedKeys(m.Requires.Infra) {
			c, err := infra.In(lw, cap)
			if err != nil {
				errf("%srequires.infra: %v", p, err)
				continue
			}
			buckets := m.Requires.Infra[cap].Buckets
			if len(buckets) > 0 && cap != "s3" {
				errf("%srequires.infra.%s: buckets are only for s3", p, cap)
			}
			if f := m.Requires.Infra[cap].Definitions; f != "" {
				if cap != model.RabbitMQ {
					errf("%srequires.infra.%s: definitions are only for rabbitmq", p, cap)
				} else if b, err := os.ReadFile(s.Resolve(f)); err != nil {
					errf("%srequires.infra.rabbitmq.definitions file not found: %s", p, f)
				} else if _, err := agentapi.ParseDefinitions(b); err != nil {
					errf("%srequires.infra.rabbitmq.definitions: %s: %v", p, f, err)
				}
			}
			req := m.Requires.Infra[cap]
			if len(req.Scripts) > 0 && cap != "cratedb" {
				errf("%srequires.infra.%s: scripts are only for cratedb", p, cap)
			}
			for _, f := range req.Scripts {
				if !isFile(s.Resolve(f)) {
					errf("%srequires.infra.%s.scripts file not found: %s", p, cap, f)
				}
			}
			if (len(req.KV) > 0 || req.KVFile != "") && cap != model.Consul {
				errf("%srequires.infra.%s: kv and kvFile are only for consul", p, cap)
			}
			if cap == model.Consul {
				kv, err := ConsulKV(s)
				if err != nil {
					errf("%v", err)
				}
				for _, k := range model.SortedKeys(kv) {
					if first, ok := keys[k]; !ok {
						keys[k] = keyValue{name, kv[k]}
					} else if !bytes.Equal(first.value, kv[k]) {
						errf("%srequires.infra.consul: the key '%s' has another value in %s", p, k, first.service)
					}
				}
			}
			for _, b := range buckets {
				if !bucketName.MatchString(b) {
					errf("%srequires.infra.s3: invalid bucket name '%s' (3 to 63 lowercase letters, digits, dots and hyphens)", p, b)
				}
			}
			checkTemplates(&r, p+"requires.infra."+cap, m.Requires.Infra[cap].Env, c.OutputNames())
		}
		var dbs []string
		for _, name := range infra.Databases(infra.SQL) {
			if _, ok := m.Requires.Infra[name]; ok {
				dbs = append(dbs, name)
			}
		}
		if len(dbs) > 1 {
			errf("%srequires.infra: a service has one SQL database, not %s", p, strings.Join(dbs, " and "))
		}
		for _, dep := range model.SortedKeys(m.Requires.Services) {
			if d, ok := lw.Services[dep]; !ok {
				errf("%srequires.services.%s: not in the workspace catalog", p, dep)
			} else if d.Manifest.Worker {
				errf("%srequires.services.%s: it is a worker, it has no HTTP port to call", p, dep)
			}
			if dep == name {
				errf("%sa service cannot require itself", p)
			}
			checkTemplates(&r, p+"requires.services."+dep, m.Requires.Services[dep].Env, infra.ServiceOutputNames)
		}

		// checkContract does not fetch anything: that happens when a scenario or a mock needs the contract
		checkContract := func(field, ref string) {
			id, fetched := strings.CutPrefix(ref, model.ContractPrefix)
			switch {
			case !fetched && !isFile(s.Resolve(ref)):
				errf("%s%s file not found: %s", p, field, ref)
			case fetched && s.Fetch == nil:
				errf("%s%s is %s, but the workspace has no contracts.fetch", p, field, ref)
			case fetched:
				if err := fetch.CheckID(id); err != nil {
					errf("%s%s: %v", p, field, err)
				}
			}
		}
		if f := m.OpenAPIPath(); f != "" {
			checkContract("provides.http.openapi", f)
		}
		for _, e := range m.Provides.Events {
			to := e.Address()
			switch {
			case to.Name == "":
				errf("%sprovides.events: one of topic, rabbitmq and sqs is required", p)
			case count(e.Topic, e.RabbitMQ, e.SQS) > 1:
				errf("%sprovides.events[%s]: only one of topic, rabbitmq and sqs", p, to.Name)
			case to.Broker != model.Kafka && (e.Avro != "" || e.Proto != ""):
				errf("%sprovides.events[%s]: avro and proto are only for Kafka topics", p, to.Name)
			case e.Channel != "" && e.AsyncAPI == "":
				errf("%sprovides.events[%s].channel is only for asyncapi", p, to.Name)
			}
			checkQueue(errf, p+"provides.events", e.SQS)
			contracts := 0
			for _, c := range []struct{ field, file string }{{"asyncapi", e.AsyncAPI}, {"avro", e.Avro}, {"proto", e.Proto}} {
				if c.file == "" {
					continue
				}
				contracts++
				checkContract(fmt.Sprintf("provides.events[%s].%s", to.Name, c.field), c.file)
			}
			if contracts > 1 {
				errf("%sprovides.events[%s]: only one of asyncapi, avro and proto", p, to.Name)
			}
			if e.Message != "" && e.Proto == "" {
				errf("%sprovides.events[%s].message is only for proto", p, to.Name)
			}
			if e.Registry != nil && e.Avro == "" && e.Proto == "" {
				errf("%sprovides.events[%s].registry is only for avro and proto", p, to.Name)
			}
		}
		if m.Mock.WireMock != "" && !isDir(s.Resolve(m.Mock.WireMock)) {
			errf("%smock.wiremock directory not found: %s", p, m.Mock.WireMock)
		}

		var callers []string
		for _, other := range lw.Names() {
			if _, ok := lw.Services[other].Manifest.Requires.Services[name]; ok {
				callers = append(callers, other)
			}
		}
		if len(callers) > 0 && !m.Mockable() {
			r.Warnings = append(r.Warnings, fmt.Sprintf("%sis called by %s but has no mock source "+
				"(mock.wiremock or provides.http.openapi); it cannot be mocked", p, strings.Join(callers, ", ")))
		}
	}

	if lw.Workspace.LegacyFlows != nil {
		r.Warnings = append(r.Warnings, "'flows:' in the workspace is no longer used and is ignored: "+
			"flows now come from @flow('name') in .flowyard files (see docs/reference.md)")
	}
	return r
}

var consulName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// ConsulKV are the keys that a service asks for; those of kv win over those of kvFile.
func ConsulKV(s *model.LoadedService) (map[string][]byte, error) {
	req := s.Manifest.Requires.Infra[model.Consul]
	out := map[string][]byte{}
	if req.KVFile != "" {
		b, err := os.ReadFile(s.Resolve(req.KVFile))
		if err != nil {
			return nil, model.Errorf("%s: requires.infra.consul.kvFile file not found: %s", s.Name, req.KVFile)
		}
		if out, err = agentapi.ParseKV(b); err != nil {
			return nil, model.Errorf("%s: requires.infra.consul.kvFile: %s: %v (it is what 'consul kv export' writes)", s.Name, req.KVFile, err)
		}
	}
	for k, v := range req.KV {
		if strings.HasPrefix(k, "/") || k == "" {
			return nil, model.Errorf("%s: requires.infra.consul.kv: the key '%s' must not be empty or start with '/'", s.Name, k)
		}
		out[k] = []byte(v)
	}
	return out, nil
}

var queueName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,75}(\.fifo)?$`)

func checkQueue(errf func(string, ...any), where, name string) {
	if name != "" && !queueName.MatchString(name) {
		errf("%s: invalid SQS queue name '%s' (letters, digits, '-' and '_'; FIFO queues end with .fifo)", where, name)
	}
}

// count is how many of these are set.
func count(values ...string) int {
	n := 0
	for _, v := range values {
		if v != "" {
			n++
		}
	}
	return n
}

func checkTemplates(r *Result, where string, env map[string]string, outputs []string) {
	for _, v := range model.SortedKeys(env) {
		for _, key := range infra.TemplateKeys(env[v]) {
			if !slices.Contains(outputs, key) {
				r.Errors = append(r.Errors, fmt.Sprintf("%s.env.%s: unknown output '{{%s}}' (available: %s)",
					where, v, key, strings.Join(outputs, ", ")))
			}
		}
	}
}

func isFile(p string) bool { st, err := os.Stat(p); return err == nil && !st.IsDir() }
func isDir(p string) bool  { st, err := os.Stat(p); return err == nil && st.IsDir() }
