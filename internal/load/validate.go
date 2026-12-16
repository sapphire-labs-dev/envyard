package load

import (
	"fmt"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/fetch"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/render"
	"github.com/sapphire-labs-dev/envyard/internal/wiremock"
)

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

// CheckName keeps a service from taking the name of something that Envyard puts in the cluster.
func CheckName(name string) error {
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

// Validate runs static checks over the manifests.
func Validate(lw *model.LoadedWorkspace) Result {
	v := &validation{lw: lw, inConsul: map[string]string{}, partitions: map[string]declared{}}
	v.workspace()
	for _, name := range lw.Names() {
		s := lw.Services[name]
		c := &serviceCheck{validation: v, s: s, m: s.Manifest}
		c.basics()
		c.consulName()
		c.consumes()
		c.image()
		c.infra()
		c.services()
		c.contracts()
		c.mocks()
		c.files()
	}
	v.topics()
	v.failures()
	v.health()
	v.Errors = append(v.Errors, infra.CheckAgreement(lw)...)
	if lw.Workspace.LegacyFlows != nil {
		v.Warnings = append(v.Warnings, "'flows:' in the workspace is no longer used and is ignored: "+
			"flows now come from @flow('name') in .flowyard files (see docs/reference.md)")
	}
	return v.Result
}

// validation is what was found so far, and what the services have to agree on.
type validation struct {
	Result
	lw         *model.LoadedWorkspace
	inConsul   map[string]string   // name in Consul -> service
	partitions map[string]declared // by topic
}

// declared is who first said how many partitions a topic has.
type declared struct {
	service    string
	partitions int
}

func (v *validation) errf(f string, a ...any) { v.Errors = append(v.Errors, fmt.Sprintf(f, a...)) }

func (v *validation) workspace() {
	ws := v.lw.Workspace
	for _, name := range model.SortedKeys(ws.Infra) {
		if err := CheckName(name); err != nil && !infraName(name) {
			v.errf("infra: %v", strings.ReplaceAll(err.Error(), "service name", "name"))
		}
	}
	v.Errors = append(v.Errors, infra.Check(v.lw)...)
	if !clusterName.MatchString(ws.Cluster.Name) {
		v.errf("invalid cluster name '%s' (up to 49 lowercase letters, digits, '.' and '-')", ws.Cluster.Name)
	}
	if n := ws.Cluster.Namespace; !serviceName.MatchString(n) {
		v.errf("invalid cluster.namespace '%s' (up to 50 lowercase letters, digits and '-', starting with a letter)", n)
	} else if n == "default" || strings.HasPrefix(n, "kube-") || n == "local-path-storage" {
		v.errf("cluster.namespace: '%s' belongs to Kubernetes, and Envyard deletes its namespace; choose another", n)
	}
	for _, p := range []struct {
		field string
		port  int
	}{{"cluster.hostPort", ws.Cluster.HostPort}, {"registry.port", ws.Registry.Port}} {
		if p.port != 0 && !isPort(p.port) {
			v.errf("%s must be from 1 to 65535 (got %d)", p.field, p.port)
		}
	}
	if t := ws.Defaults.ImageTag; !imageTag.MatchString(t) {
		v.errf("defaults.imageTag: '%s' is not a valid image tag", t)
	}
	if f := ws.Contracts.Fetch; f != "" && (!strings.Contains(f, fetch.ID) || !strings.Contains(f, fetch.File)) {
		v.errf("contracts.fetch must use %s (which contract) and %s (where to write it)", fetch.ID, fetch.File)
	}
	if ws.Contracts.Limit < 0 {
		v.errf("contracts.limit must be at least 1 (got %d)", ws.Contracts.Limit)
	}
}

func isPort(n int) bool { return n >= 1 && n <= 65535 }

// serviceCheck checks one service. Its errors start with the name of the service.
type serviceCheck struct {
	*validation
	s *model.LoadedService
	m *model.Service
}

func (c *serviceCheck) errf(f string, a ...any) { c.validation.errf(c.s.Name+": "+f, a...) }

func (c *serviceCheck) basics() {
	m := c.m
	if err := CheckName(c.s.Name); err != nil {
		c.validation.errf("%v", err)
	}
	if !m.Worker && !isPort(m.Port) {
		c.errf("port must be from 1 to 65535 (got %d)", m.Port)
	}
	if m.HealthPort != 0 && !isPort(m.HealthPort) {
		c.errf("healthPort must be from 1 to 65535 (got %d)", m.HealthPort)
	}
	seen := map[int]bool{m.Port: true}
	if p := m.Metrics.Port; p != 0 && !isPort(p) {
		c.errf("metrics.port must be from 1 to 65535 (got %d)", p)
	}
	if p := m.Metrics.Path; p != "" && !strings.HasPrefix(p, "/") {
		c.errf("metrics.path must start with / (got '%s')", p)
	}
	for _, port := range m.MorePorts {
		switch {
		case !isPort(port):
			c.errf("morePorts must be from 1 to 65535 (got %d)", port)
		case port == agentapi.AdminPort:
			c.errf("morePorts: Envyard uses the port %d", port)
		case seen[port]:
			c.errf("morePorts: the port %d is there twice", port)
		}
		seen[port] = true
	}
	if v := c.lw.Workspace.Services[c.s.Name].Version; v != "" && !imageTag.MatchString(v) {
		c.validation.errf("services.%s.version: '%s' is not a valid image tag (letters, digits, '.', '_' and '-'); a branch goes in 'ref'", c.s.Name, v)
	}
}

// consulName checks the name that the others find the service by.
func (c *serviceCheck) consulName() {
	if c.m.Worker {
		if c.m.Provides.Consul.Name != "" || len(c.m.Provides.Consul.Tags) > 0 {
			c.errf("provides.consul: a worker has no port to be found at")
		}
		return
	}
	n := c.s.ConsulName()
	if !consulName.MatchString(n) {
		c.errf("provides.consul: invalid name '%s' (letters, digits, '-', '_' and '.')", n)
	}
	if other, ok := c.inConsul[n]; ok {
		c.errf("provides.consul: '%s' is also the name of %s", n, other)
	}
	c.inConsul[n] = c.s.Name
}

func (c *serviceCheck) consumes() {
	seen := map[model.Address]bool{}
	for _, in := range c.m.Consumes {
		from := in.Address()
		switch {
		case from.Name == "":
			c.errf("consumes: one of topic, rabbitmq and sqs is required")
			continue
		case count(in.Topic, in.RabbitMQ, in.SQS) > 1:
			c.errf("consumes[%s]: only one of topic, rabbitmq and sqs", from.Name)
		case seen[from]:
			c.errf("consumes[%s]: listed twice", from.Name)
		case in.Partitions < 0:
			c.errf("consumes[%s].partitions must be at least 1 (got %d)", from.Name, in.Partitions)
		case in.Partitions > 0 && from.Broker != model.Kafka:
			c.errf("consumes[%s].partitions is only for Kafka topics", from.Name)
		case in.From != "" && from.Broker != model.RabbitMQ:
			c.errf("consumes[%s].from is only for RabbitMQ queues", from.Name)
		case in.From != "" && !strings.Contains(in.From, "/"):
			c.errf("consumes[%s].from must be an exchange and a routing key, as in orders/order.created (got '%s')", from.Name, in.From)
		case strings.Contains(in.RabbitMQ, "*"):
			c.errf("consumes[%s]: it is the name of a queue, without *", from.Name)
		}
		seen[from] = true
		c.queue("consumes", in.SQS)
		if _, ok := c.m.Requires.Infra[from.Broker]; !ok {
			c.errf("consumes[%s] needs %s in requires.infra", from.Name, from.Broker)
		}
		if in.Partitions > 0 && from.Broker == model.Kafka {
			c.agreeOnPartitions(in.Topic, in.Partitions)
		}
	}
}

func (c *serviceCheck) agreeOnPartitions(topic string, n int) {
	if d, ok := c.partitions[topic]; !ok {
		c.partitions[topic] = declared{c.s.Name, n}
	} else if d.partitions != n {
		c.errf("consumes[%s].partitions is %d, but %s says %d: a topic has one number of partitions", topic, n, d.service, d.partitions)
	}
}

func (c *serviceCheck) image() {
	m := c.m
	if m.External() {
		if m.Image != nil || m.Worker || m.Health != "" || len(m.MorePorts)+len(m.Env)+len(m.Files)+len(m.Consumes)+len(m.Requires.Infra)+len(m.Requires.Services) > 0 {
			c.errf("it is External, so it never runs: it only has name, port, provides and mock")
		}
		return
	}
	if m.Image == nil || (m.Image.Repository == "" && m.Image.Build == nil) {
		c.errf("image.repository or image.build is required")
	}
	if m.Image != nil && m.Image.Build != nil {
		t := m.Image.Build.Type
		if !slices.Contains([]string{"jib", "dockerfile", "command"}, t) {
			c.errf("image.build.type must be jib | dockerfile | command (got '%s')", t)
		}
		if t == "command" && m.Image.Build.Command == "" {
			c.errf("image.build.command is required when type is 'command'")
		}
	}
	if m.Worker && (m.Port != 0 || m.HealthPort != 0 || len(m.MorePorts) > 0 || m.Health != "" || m.Provides.HTTP != nil || m.Mock.WireMock != "") {
		c.errf("a worker has no HTTP port: remove port, morePorts, health, healthPort, provides.http and mock, or 'worker: true'")
	}
}

func (c *serviceCheck) infra() {
	asked := c.m.Requires.Infra
	for _, name := range model.SortedKeys(asked) {
		capability, err := infra.In(c.lw, name)
		if err != nil {
			c.errf("requires.infra: %v", err)
			continue
		}
		for _, e := range infra.CheckRequirement(c.s, capability) {
			c.errf("%s", e)
		}
		c.templates("requires.infra."+name, asked[name].Env, capability.OutputNames())
	}
	var dbs []string
	for _, name := range infra.Databases(infra.SQL) {
		if _, ok := asked[name]; ok {
			dbs = append(dbs, name)
		}
	}
	if len(dbs) > 1 {
		c.errf("requires.infra: a service has one SQL database, not %s", strings.Join(dbs, " and "))
	}
}

func (c *serviceCheck) services() {
	for _, dep := range model.SortedKeys(c.m.Requires.Services) {
		if d, ok := c.lw.Services[dep]; !ok {
			c.errf("requires.services.%s: not in the workspace catalog", dep)
		} else if d.Manifest.Worker {
			c.errf("requires.services.%s: it is a worker, it has no HTTP port to call", dep)
		}
		if dep == c.s.Name {
			c.errf("a service cannot require itself")
		}
		c.templates("requires.services."+dep, c.m.Requires.Services[dep].Env, infra.ServiceOutputNames)
	}
}

// templates checks the {{outputs}} that some variables use.
func (c *serviceCheck) templates(where string, env map[string]string, outputs []string) {
	for _, name := range model.SortedKeys(env) {
		for _, key := range infra.TemplateKeys(env[name]) {
			if !slices.Contains(outputs, key) {
				c.errf("%s.env.%s: unknown output '{{%s}}' (available: %s)", where, name, key, strings.Join(outputs, ", "))
			}
		}
	}
}

func (c *serviceCheck) contracts() {
	if f := c.m.OpenAPIPath(); f != "" {
		c.contract("provides.http.openapi", f)
	}
	if h := c.m.Provides.HTTP; h != nil {
		for _, e := range h.Protobuf {
			where := fmt.Sprintf("provides.http.protobuf[%s]", e.Operation)
			if method, path, ok := strings.Cut(e.Operation, " "); !ok || method != strings.ToUpper(method) || !strings.HasPrefix(path, "/") {
				c.errf("%s: operation is the method and the path, like 'GET /products/{id}'", where)
			}
			if e.Proto == "" || (e.Request == "" && e.Response == "") {
				c.errf("%s: it needs proto, and request or response with the name of the message", where)
				continue
			}
			c.contract(where+".proto", e.Proto)
		}
	}
	for _, e := range c.m.Provides.Events {
		to := e.Address()
		switch {
		case to.Name == "":
			c.errf("provides.events: one of topic, rabbitmq and sqs is required")
		case count(e.Topic, e.RabbitMQ, e.SQS) > 1:
			c.errf("provides.events[%s]: only one of topic, rabbitmq and sqs", to.Name)
		case to.Broker != model.Kafka && (e.Avro != "" || e.Proto != ""):
			c.errf("provides.events[%s]: avro and proto are only for Kafka topics", to.Name)
		case e.Channel != "" && e.AsyncAPI == "":
			c.errf("provides.events[%s].channel is only for asyncapi", to.Name)
		}
		c.queue("provides.events", e.SQS)
		for _, f := range []struct{ field, file string }{{"asyncapi", e.AsyncAPI}, {"avro", e.Avro}, {"proto", e.Proto}} {
			if f.file != "" {
				c.contract(fmt.Sprintf("provides.events[%s].%s", to.Name, f.field), f.file)
			}
		}
		if count(e.AsyncAPI, e.Avro, e.Proto) > 1 {
			c.errf("provides.events[%s]: only one of asyncapi, avro and proto", to.Name)
		}
		if e.Message != "" && e.Proto == "" {
			c.errf("provides.events[%s].message is only for proto", to.Name)
		}
		if e.Registry != nil && e.Avro == "" && e.Proto == "" {
			c.errf("provides.events[%s].registry is only for avro and proto", to.Name)
		}
	}
}

// contract does not fetch anything: that happens when a scenario or a mock needs the contract.
func (c *serviceCheck) contract(field, ref string) {
	id, fetched := strings.CutPrefix(ref, model.ContractPrefix)
	switch {
	case !fetched && !isFile(c.s.Resolve(ref)):
		c.errf("%s file not found: %s", field, ref)
	case fetched && c.s.Fetch == nil:
		c.errf("%s is %s, but the workspace has no contracts.fetch", field, ref)
	case fetched:
		if err := fetch.CheckID(id); err != nil {
			c.errf("%s: %v", field, err)
		}
	}
}

func (c *serviceCheck) mocks() {
	if dir := c.m.Mock.WireMock; dir != "" && !isDir(c.s.Resolve(dir)) {
		c.errf("mock.wiremock directory not found: %s", dir)
	} else if dir != "" {
		if _, err := wiremock.Read(c.s.Resolve(dir)); err != nil {
			c.errf("mock.wiremock: %v", err)
		}
	}
	var callers []string
	for _, other := range c.lw.Names() {
		if _, ok := c.lw.Services[other].Manifest.Requires.Services[c.s.Name]; ok {
			callers = append(callers, other)
		}
	}
	if len(callers) > 0 && !c.m.Mockable() {
		c.Warnings = append(c.Warnings, fmt.Sprintf("%s: is called by %s but has no mock source "+
			"(mock.wiremock or provides.http.openapi); it cannot be mocked", c.s.Name, strings.Join(callers, ", ")))
	}
}

// maxFiles is what fits in a ConfigMap, with what Kubernetes adds to it.
const maxFiles = 900 << 10

func (c *serviceCheck) files() {
	for _, target := range model.SortedKeys(c.m.Files) {
		if !path.IsAbs(target) {
			c.errf("files: '%s' must be an absolute path in the container", target)
		}
		if f := c.m.Files[target]; !isFile(c.s.Resolve(f)) {
			c.errf("files: file not found: %s", f)
			return
		}
	}
	files, err := render.ServiceFiles(c.lw, c.s)
	if err != nil {
		c.validation.errf("%v", err)
	}
	total := 0
	for _, target := range model.SortedKeys(files) {
		total += len(files[target])
		if !utf8.ValidString(files[target]) {
			c.errf("files: %s is not a text file", c.m.Files[target])
		}
	}
	if total > maxFiles {
		c.errf("files: they have %d KB; the limit is %d KB", total>>10, maxFiles>>10)
	}
}

// failures checks the rules that give causes to the failures.
func (v *validation) failures() {
	for _, r := range v.lw.Workspace.Failures {
		if _, err := regexp.Compile(r.Match); err != nil || r.Match == "" || r.Cause == "" {
			v.errf("failures: each one needs a 'match', which is a regular expression, and a 'cause' (got '%s' and '%s')", r.Match, r.Cause)
		}
	}
}

// topics checks those that the workspace declares, as if a service published them.
func (v *validation) topics() {
	if len(v.lw.Workspace.Topics) == 0 {
		return
	}
	s := v.lw.Outside()
	(&serviceCheck{validation: v, s: s, m: s.Manifest}).contracts()
}

// health warns of the services that count as ready too early.
func (v *validation) health() {
	var without []string
	for _, name := range v.lw.Names() {
		if m := v.lw.Services[name].Manifest; m.Health == "" && !m.Worker && !m.External() {
			without = append(without, name)
		}
	}
	if len(without) > 0 {
		v.Warnings = append(v.Warnings, fmt.Sprintf("%s: without 'health', a service counts as ready when its port opens, "+
			"which may be before it can work", strings.Join(without, ", ")))
	}
}

func (c *serviceCheck) queue(where, name string) {
	if name != "" && !queueName.MatchString(name) {
		c.errf("%s: invalid SQS queue name '%s' (letters, digits, '-' and '_'; FIFO queues end with .fifo)", where, name)
	}
}

var (
	consulName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	queueName  = regexp.MustCompile(`^[A-Za-z0-9_-]{1,75}(\.fifo)?$`)
)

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

func isFile(p string) bool { st, err := os.Stat(p); return err == nil && !st.IsDir() }
func isDir(p string) bool  { st, err := os.Stat(p); return err == nil && st.IsDir() }
