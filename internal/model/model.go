// Package model holds the Envyard manifests: the workspace catalog and each service's envyard.yaml.
package model

import (
	"cmp"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"
)

// Error is a user-facing error: printed without a stack trace.
type Error struct{ Msg string }

// Error returns the message.
func (e *Error) Error() string { return e.Msg }

// Errorf builds a user-facing error.
func Errorf(format string, args ...any) error { return &Error{Msg: fmt.Sprintf(format, args...)} }

// APIVersion is the format of the YAML files that this Envyard reads.
const APIVersion = "envyard.io/v1alpha1"

// Workspace is the catalog of services. Lives in envyard-workspace.yaml.
// Flows are not declared here: they come from the @flow of .flowyard files.
type Workspace struct {
	APIVersion string                `yaml:"apiVersion"`
	Kind       string                `yaml:"kind"`
	Name       string                `yaml:"name"`
	Cluster    Cluster               `yaml:"cluster"`
	Defaults   Defaults              `yaml:"defaults"`
	Registry   Registry              `yaml:"registry"`
	Contracts  Contracts             `yaml:"contracts"`
	Services   map[string]ServiceRef `yaml:"services"`
	Infra      map[string]InfraSpec  `yaml:"infra"`
	// Topics are the Kafka topics that nobody in the catalog publishes, with the contract of their messages.
	Topics map[string]Topic `yaml:"topics"`
	// Failures name the causes of the failures in the history. The first one that matches counts.
	Failures []FailureRule `yaml:"failures"`
	// LegacyFlows is the v0.1 'flows:' list; only read to tell users to migrate.
	LegacyFlows any `yaml:"flows"`
}

// FailureRule gives a cause to the failures that match a regular expression.
type FailureRule struct {
	Match string `yaml:"match"`
	Cause string `yaml:"cause"`
}

// Topic is a Kafka topic that somebody outside the workspace publishes. Its files are relative to the workspace. Without
// a contract it only says that the topic is known.
type Topic struct {
	AsyncAPI string `yaml:"asyncapi"`
	Channel  string `yaml:"channel"`
	Avro     string `yaml:"avro"`
	Proto    string `yaml:"proto"`
	Message  string `yaml:"message"`
	Registry *bool  `yaml:"registry"`
}

// InfraSpec is a piece of infrastructure that Envyard does not have, which services ask for in requires.infra by its
// name, or another Image and Memory for one that it has.
type InfraSpec struct {
	Image     string            `yaml:"image"`
	Port      int               `yaml:"port"`
	MorePorts []int             `yaml:"morePorts"`
	Args      []string          `yaml:"args"`
	Env       map[string]string `yaml:"env"`
	Health    string            `yaml:"health"` // an HTTP path; default: it is ready when the port takes connections
	Memory    string            `yaml:"memory"`
	Files     map[string]string `yaml:"files"` // path in the container -> file, relative to the workspace
}

// Cluster is the kind cluster of the workspace.
type Cluster struct {
	Name      string `yaml:"name"`
	Namespace string `yaml:"namespace"`
	// HostPort is where the entrypoint of the flow answers on this machine; 0: the first free one from DefaultHostPort.
	HostPort int `yaml:"hostPort"`
}

// What a workspace that does not choose gets. Both ports are only where the search for a free one starts.
const (
	DefaultName         = "envyard" // of the cluster and of the namespace
	DefaultHostPort     = 30080
	DefaultRegistryPort = 5001
)

// Registry configures where published images come from.
type Registry struct {
	// Local runs a registry on localhost:5001 and makes the kind nodes use it as a mirror of the image
	// hosts of the catalog (e.g. ghcr.io). It simulates the company registry without credentials.
	Local bool `yaml:"local"`
	// Port is where it listens on this machine; 0: the first free one from DefaultRegistryPort.
	Port int `yaml:"port"`
}

// Contracts says where the contracts that are not in the service repositories come from.
type Contracts struct {
	// Fetch is a command line that writes the contract {{id}} to {{file}}. It runs in the folder of the workspace, once
	// for each "contract:<id>" that is needed.
	Fetch string `yaml:"fetch"`
	// Limit is how many contracts a run may fetch; default 200.
	Limit int `yaml:"limit"`
}

// ContractPrefix marks, in the fields of a contract, an id for Contracts.Fetch instead of a file of the service.
const ContractPrefix = "contract:"

// Defaults apply to every service unless a command overrides them.
type Defaults struct {
	ImageTag string `yaml:"imageTag"`
}

// ServiceRef says where a service manifest lives: a workspace folder (Path) or a git repository (Repo).
type ServiceRef struct {
	Path string `yaml:"path"` // folder relative to the workspace file
	Repo string `yaml:"repo"` // git URL (https, ssh or file://)
	Ref  string `yaml:"ref"`  // branch, tag or commit; default: the remote's default branch
	Dir  string `yaml:"dir"`  // folder inside the repo (monorepos); default: the root
	// Version is the tag of the published image that runs; default: defaults.imageTag.
	Version string `yaml:"version"`
}

// ApplyDefaults fills optional fields.
func (w *Workspace) ApplyDefaults() {
	if w.Cluster.Name == "" {
		w.Cluster.Name = DefaultName
	}
	if w.Cluster.Namespace == "" {
		w.Cluster.Namespace = DefaultName
	}
	if w.Defaults.ImageTag == "" {
		w.Defaults.ImageTag = "latest"
	}
	if w.Services == nil {
		w.Services = map[string]ServiceRef{}
	}
}

// Service is the per-service manifest (envyard.yaml at the root of each service repo).
type Service struct {
	APIVersion string            `yaml:"apiVersion"`
	Kind       string            `yaml:"kind"`
	Name       string            `yaml:"name"`
	Image      *Image            `yaml:"image"`
	Port       int               `yaml:"port"`
	MorePorts  []int             `yaml:"morePorts"` // others that services call, e.g. gRPC: nothing records them
	Health     string            `yaml:"health"`
	HealthPort int               `yaml:"healthPort"` // default: Port
	Worker     bool              `yaml:"worker"`     // no HTTP port: it only talks to its infrastructure (e.g. Kafka)
	Resources  Resources         `yaml:"resources"`
	Env        map[string]string `yaml:"env"`
	Files      map[string]string `yaml:"files"` // path in the container -> file, relative to the manifest
	Metrics    Metrics           `yaml:"metrics"`
	Provides   Provides          `yaml:"provides"`
	Consumes   []Consumption     `yaml:"consumes"`
	Requires   Requires          `yaml:"requires"`
	Mock       Mock              `yaml:"mock"`
}

// Kinds of a manifest.
const (
	KindWorkspace = "Workspace"
	KindService   = "Service"
	KindExternal  = "External"
)

// External says that the service is of somebody else: it never runs for real, so it has no image.
func (s *Service) External() bool { return s.Kind == KindExternal }

// ProbePort is the port that says whether the service is ready.
func (s *Service) ProbePort() int {
	if s.HealthPort != 0 {
		return s.HealthPort
	}
	return s.Port
}

// Metrics is where a service shows its metrics, in the format of Prometheus.
type Metrics struct {
	Path string `yaml:"path"` // default: /metrics
	Port int    `yaml:"port"` // default: the one of the service
}

// MetricsAt is the path and the port of the metrics.
func (s *Service) MetricsAt() (path string, port int) {
	return cmp.Or(s.Metrics.Path, "/metrics"), cmp.Or(s.Metrics.Port, s.Port)
}

// InnerPorts are the ports that the service has inside the cluster, besides the main one.
func (s *Service) InnerPorts() []int {
	out := slices.Clone(s.MorePorts)
	if p := s.Metrics.Port; p != 0 && p != s.Port && !slices.Contains(out, p) {
		out = append(out, p)
	}
	return out
}

// Image says how a service image is named and, optionally, how to build it from source.
type Image struct {
	Repository string `yaml:"repository"`
	Build      *Build `yaml:"build"`
}

// Build says how to build an image from the service folder. Type is "jib", "dockerfile" or "command".
type Build struct {
	Type       string `yaml:"type"`
	Dockerfile string `yaml:"dockerfile"`
	Context    string `yaml:"context"`
	Command    string `yaml:"command"`
}

// Resources are the container limits of a service.
type Resources struct {
	Memory string `yaml:"memory"`
	CPU    string `yaml:"cpu"`
}

// Provides lists the contracts a service offers: its HTTP API and the messages it publishes.
type Provides struct {
	HTTP   *HTTP       `yaml:"http"`
	Consul ConsulEntry `yaml:"consul"` // how others find it in Consul
	Events []Event     `yaml:"events"`
}

// ConsulEntry is the entry of a service in Consul. It may be written as just its name.
type ConsulEntry struct {
	Name string   `yaml:"name"` // default: the name of the service
	Tags []string `yaml:"tags"`
}

// UnmarshalYAML reads a name or {name, tags}.
func (c *ConsulEntry) UnmarshalYAML(read func(any) error) error {
	if read(&c.Name) == nil {
		return nil
	}
	type plain ConsulEntry
	return read((*plain)(c))
}

// HTTP has the contract of the endpoints of a service: its OpenAPI document and, for the bodies that are not JSON, their
// Protobuf messages.
type HTTP struct {
	OpenAPI  string          `yaml:"openapi"`
	Protobuf []ProtoEndpoint `yaml:"protobuf"`
}

// ProtoEndpoint is an operation whose bodies are Protobuf. In scenarios they are JSON.
type ProtoEndpoint struct {
	Operation string `yaml:"operation"` // "GET /products/{id}"
	Proto     string `yaml:"proto"`     // a .proto file
	Request   string `yaml:"request"`   // the message of the request; "": it is not Protobuf
	Response  string `yaml:"response"`  // and the one of the responses below 400
}

// Brokers: the capabilities that carry messages.
const (
	Kafka    = "kafka"
	RabbitMQ = "rabbitmq"
	SQS      = "sqs"
)

// Consul is the capability with keys and the addresses of the services.
const Consul = "consul"

// Address is where messages go: a Kafka topic, an SQS queue or, in RabbitMQ, "exchange/routing key" or the queue of
// the default exchange.
type Address struct{ Broker, Name string }

func addressOf(topic, rabbit, sqs string) Address {
	switch {
	case rabbit != "":
		return Address{RabbitMQ, rabbit}
	case sqs != "":
		return Address{SQS, sqs}
	}
	return Address{Kafka, topic}
}

// Event is what this service publishes to a topic, an exchange or a queue, and the contract of its messages: one of
// AsyncAPI (JSON), Avro or Proto. The last two are for Kafka.
type Event struct {
	Topic    string `yaml:"topic"`    // Kafka
	RabbitMQ string `yaml:"rabbitmq"` // "exchange/routing key", where * is any text, or a queue
	SQS      string `yaml:"sqs"`      // a queue
	AsyncAPI string `yaml:"asyncapi"`
	Channel  string `yaml:"channel"` // its name in the AsyncAPI document; default: the topic, the queue or the routing key
	Avro     string `yaml:"avro"`    // an .avsc file
	Proto    string `yaml:"proto"`   // a .proto file
	Message  string `yaml:"message"` // which message of the .proto file; default: the first one
	// Registry: false is for Avro and Protobuf messages without a Schema Registry: they are just the encoded value.
	Registry *bool `yaml:"registry"`
}

// Address is where the messages go.
func (e Event) Address() Address { return addressOf(e.Topic, e.RabbitMQ, e.SQS) }

// ChannelName is the name of the messages in the AsyncAPI document.
func (e Event) ChannelName() string {
	if e.Channel != "" {
		return e.Channel
	}
	name := e.Address().Name
	if exchange, key, ok := strings.Cut(e.RabbitMQ, "/"); ok {
		if key == "" {
			return exchange
		}
		return key
	}
	return name
}

// Consumption is a topic or a queue this service reads. Envyard creates topics and SQS queues before the services
// start, and waits until the service is reading Kafka and RabbitMQ before running scenarios.
type Consumption struct {
	Topic      string `yaml:"topic"`
	RabbitMQ   string `yaml:"rabbitmq"`   // a queue
	SQS        string `yaml:"sqs"`        // a queue
	From       string `yaml:"from"`       // RabbitMQ: the "exchange/routing key" bound to the queue, to show it on the map
	Partitions int    `yaml:"partitions"` // Kafka; default 1
}

// Address is what it reads.
func (c Consumption) Address() Address { return addressOf(c.Topic, c.RabbitMQ, c.SQS) }

// Requires lists what a service needs: infrastructure and other services.
type Requires struct {
	Infra    map[string]InfraRequirement   `yaml:"infra"`
	Services map[string]ServiceRequirement `yaml:"services"`
}

// InfraRequirement asks for a piece of infrastructure and maps its outputs to env vars.
type InfraRequirement struct {
	Database string   `yaml:"database"`
	Buckets  []string `yaml:"buckets"` // s3: created before the services start
	// Definitions is a RabbitMQ definitions file (what "rabbitmqctl export_definitions" writes): its exchanges, queues
	// and bindings are created before the services start.
	Definitions string `yaml:"definitions"`
	// Scripts are .sql files that run in CrateDB before the services start.
	Scripts []string `yaml:"scripts"`
	// KV are keys of Consul and KVFile a file that "consul kv export" wrote: they are there when the services start.
	KV     map[string]string `yaml:"kv"`
	KVFile string            `yaml:"kvFile"`
	Env    map[string]string `yaml:"env"`
}

// ServiceRequirement maps the address of another service to env vars.
type ServiceRequirement struct {
	Env map[string]string `yaml:"env"`
}

// Mock says how to mock THIS service when it is on the boundary.
type Mock struct {
	WireMock string `yaml:"wiremock"`
}

// ApplyDefaults fills optional fields.
func (s *Service) ApplyDefaults() {
	if s.Port == 0 && !s.Worker {
		s.Port = 8080
	}
	if s.Resources.Memory == "" {
		s.Resources.Memory = "512Mi"
	}
	if s.Env == nil {
		s.Env = map[string]string{}
	}
	if s.Requires.Infra == nil {
		s.Requires.Infra = map[string]InfraRequirement{}
	}
	if s.Requires.Services == nil {
		s.Requires.Services = map[string]ServiceRequirement{}
	}
}

// OpenAPIPath returns the declared OpenAPI file (relative) or "".
func (s *Service) OpenAPIPath() string {
	if s.Provides.HTTP == nil {
		return ""
	}
	return s.Provides.HTTP.OpenAPI
}

// ConsulName is how other services find this one in Consul.
func (s *LoadedService) ConsulName() string {
	if n := s.Manifest.Provides.Consul.Name; n != "" {
		return n
	}
	return s.Name
}

// Mockable reports whether a mock can be generated for this service.
func (s *Service) Mockable() bool {
	return s.External() || s.Mock.WireMock != "" || s.OpenAPIPath() != "" || (s.Provides.HTTP != nil && len(s.Provides.HTTP.Protobuf) > 0)
}

// Reads tells whether a service consumes what goes to an address. For a RabbitMQ exchange it is not known: the queue says.
func (s *Service) Reads(a Address) bool {
	return slices.ContainsFunc(s.Consumes, func(c Consumption) bool { return c.Address() == a })
}

// Publishes returns the declared events of an address. In RabbitMQ both the declaration and the address may have *: the
// exact one wins, then all that match.
func (s *Service) Publishes(a Address) []Event {
	var like []Event
	for _, e := range s.Provides.Events {
		d := e.Address()
		switch {
		case d == a:
			return []Event{e}
		case a.Broker == RabbitMQ && d.Broker == RabbitMQ && (Matches(d.Name, a.Name) || Matches(a.Name, d.Name)):
			like = append(like, e)
		}
	}
	return like
}

// Publisher returns the first service that declares an address in provides.events, and its declarations; after them, who
// publishes the topics of the workspace.
func (lw *LoadedWorkspace) Publisher(a Address) (*LoadedService, []Event) {
	for _, name := range lw.Names() {
		s := lw.Services[name]
		if evs := s.Manifest.Publishes(a); len(evs) > 0 {
			return s, evs
		}
	}
	if _, ok := lw.Workspace.Topics[a.Name]; ok && a.Broker == Kafka {
		w := lw.Outside()
		return w, w.Manifest.Publishes(a)
	}
	return nil, nil
}

// OutsideName is how messages call who publishes the topics of the workspace.
const OutsideName = "workspace topics"

// Outside stands for whoever publishes the topics of the workspace. It is not in the catalog.
func (lw *LoadedWorkspace) Outside() *LoadedService {
	m := &Service{}
	for _, name := range SortedKeys(lw.Workspace.Topics) {
		t := lw.Workspace.Topics[name]
		m.Provides.Events = append(m.Provides.Events, Event{Topic: name, AsyncAPI: t.AsyncAPI, Channel: t.Channel,
			Avro: t.Avro, Proto: t.Proto, Message: t.Message, Registry: t.Registry})
	}
	return &LoadedService{Name: OutsideName, Dir: lw.Root(), Manifest: m, Fetch: lw.Fetch}
}

// Matches compares a name with a pattern, where * is any text (also with slashes).
func Matches(pattern, name string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == name
	}
	rest, ok := strings.CutPrefix(name, parts[0])
	if !ok {
		return false
	}
	for _, p := range parts[1 : len(parts)-1] {
		i := strings.Index(rest, p)
		if i < 0 {
			return false
		}
		rest = rest[i+len(p):]
	}
	return strings.HasSuffix(rest, parts[len(parts)-1])
}

// BucketOwners lists the services that declare an S3 bucket.
func (lw *LoadedWorkspace) BucketOwners(bucket string) []string {
	var out []string
	for _, name := range lw.Names() {
		if slices.Contains(lw.Services[name].Manifest.Requires.Infra["s3"].Buckets, bucket) {
			out = append(out, name)
		}
	}
	return out
}

// LoadedService is a manifest plus the directory that holds it.
type LoadedService struct {
	Name     string
	Dir      string
	Manifest *Service
	Source   string // where it came from: "services/orders", "git <url>@<ref> (<sha>)", "local ../orders"
	FromPath bool   // Source is a plain workspace path (nothing to report)
	Repo     string // folder of its clone, which its files cannot leave; "": it has none
	// Fetch gets a contract that is not in the service, by its id, and returns the file.
	Fetch func(id string) (string, error)
}

// Resolve returns an absolute path for a file referenced by the manifest.
// When it leaves the repository of the service, it is one that does not exist: whoever can change a branch must not read
// the files of who runs it.
func (s *LoadedService) Resolve(rel string) string {
	file := filepath.Join(s.Dir, rel)
	if s.Repo != "" {
		if in, err := filepath.Rel(s.Repo, file); err != nil || !filepath.IsLocal(in) {
			return filepath.Join(s.Repo, ".git", "outside of the repository")
		}
	}
	return file
}

// Contract returns the file of a contract named by the manifest: one of the service, or a fetched one.
func (s *LoadedService) Contract(ref string) (string, error) {
	id, fetched := strings.CutPrefix(ref, ContractPrefix)
	if !fetched {
		return s.Resolve(ref), nil
	}
	if s.Fetch == nil {
		return "", Errorf("%s uses %s, but the workspace has no contracts.fetch", s.Name, ref)
	}
	return s.Fetch(id)
}

// LoadedWorkspace is a workspace plus every service manifest it references.
type LoadedWorkspace struct {
	File      string
	Workspace *Workspace
	Services  map[string]*LoadedService
	// Fetch gets a contract by its id, as in the services.
	Fetch func(id string) (string, error)
}

// Root is the directory of the workspace file.
func (lw *LoadedWorkspace) Root() string { return filepath.Dir(lw.File) }

// Service returns a catalog entry or a user-facing error.
func (lw *LoadedWorkspace) Service(name string) (*LoadedService, error) {
	s, ok := lw.Services[name]
	if !ok {
		return nil, Errorf("service '%s' is not in the workspace catalog", name)
	}
	return s, nil
}

// MustService is Service for names already validated against the catalog.
func (lw *LoadedWorkspace) MustService(name string) *LoadedService {
	s, err := lw.Service(name)
	if err != nil {
		panic(err)
	}
	return s
}

// Names returns the catalog names, sorted.
func (lw *LoadedWorkspace) Names() []string { return SortedKeys(lw.Services) }

// SortedKeys returns the keys of a string-keyed map in order.
func SortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
