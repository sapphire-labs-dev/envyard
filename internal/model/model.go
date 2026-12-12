// Package model holds the Envyard manifests: the workspace catalog and each service's envyard.yaml.
package model

import (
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
	// LegacyFlows is the v0.1 'flows:' list; only read to tell users to migrate.
	LegacyFlows any `yaml:"flows"`
}

// Cluster is the kind cluster of the workspace.
type Cluster struct {
	Name     string `yaml:"name"`
	HostPort int    `yaml:"hostPort"`
}

// Registry configures where published images come from.
type Registry struct {
	// Local runs a registry on localhost:5001 and makes the kind nodes use it as a mirror of the image
	// hosts of the catalog (e.g. ghcr.io). It simulates the company registry without credentials.
	Local bool `yaml:"local"`
}

// Contracts says where the contracts that are not in the service repositories come from.
type Contracts struct {
	// Fetch is a command line that writes the contract {{id}} to {{file}}. It runs in the folder of the workspace, once
	// for each "contract:<id>" that is needed.
	Fetch string `yaml:"fetch"`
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
		w.Cluster.Name = "envyard"
	}
	if w.Cluster.HostPort == 0 {
		w.Cluster.HostPort = 30080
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
	Health     string            `yaml:"health"`
	Worker     bool              `yaml:"worker"` // no HTTP port: it only talks to its infrastructure (e.g. Kafka)
	Resources  Resources         `yaml:"resources"`
	Env        map[string]string `yaml:"env"`
	Provides   Provides          `yaml:"provides"`
	Consumes   []Consumption     `yaml:"consumes"`
	Requires   Requires          `yaml:"requires"`
	Mock       Mock              `yaml:"mock"`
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

// Provides lists the contracts a service offers: its HTTP API and the topics it publishes.
type Provides struct {
	HTTP   *HTTP   `yaml:"http"`
	Events []Event `yaml:"events"`
}

// HTTP points at the OpenAPI document of a service.
type HTTP struct {
	OpenAPI string `yaml:"openapi"`
}

// Event is a topic this service publishes, and the contract of its messages: one of AsyncAPI (JSON), Avro or Proto.
// The last two are for messages with a Schema Registry.
type Event struct {
	Topic    string `yaml:"topic"`
	AsyncAPI string `yaml:"asyncapi"`
	Avro     string `yaml:"avro"`    // an .avsc file
	Proto    string `yaml:"proto"`   // a .proto file
	Message  string `yaml:"message"` // which message of the .proto file; default: the first one
}

// Consumption is a topic this service reads. Envyard creates it before the services start and waits until the
// service is reading it before running scenarios.
type Consumption struct {
	Topic      string `yaml:"topic"`
	Partitions int    `yaml:"partitions"` // default 1
}

// Requires lists what a service needs: infrastructure and other services.
type Requires struct {
	Infra    map[string]InfraRequirement   `yaml:"infra"`
	Services map[string]ServiceRequirement `yaml:"services"`
}

// InfraRequirement asks for a piece of infrastructure and maps its outputs to env vars.
type InfraRequirement struct {
	Database string            `yaml:"database"`
	Buckets  []string          `yaml:"buckets"` // s3: created before the services start
	Env      map[string]string `yaml:"env"`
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

// Mockable reports whether a mock can be generated for this service.
func (s *Service) Mockable() bool { return s.Mock.WireMock != "" || s.OpenAPIPath() != "" }

// PublishesTopic returns the event declaration for a topic, if any.
func (s *Service) PublishesTopic(topic string) (Event, bool) {
	for _, e := range s.Provides.Events {
		if e.Topic == topic {
			return e, true
		}
	}
	return Event{}, false
}

// Publisher returns the service that declares a topic in provides.events, and that declaration.
func (lw *LoadedWorkspace) Publisher(topic string) (*LoadedService, Event, bool) {
	for _, name := range lw.Names() {
		s := lw.Services[name]
		if e, ok := s.Manifest.PublishesTopic(topic); ok {
			return s, e, true
		}
	}
	return nil, Event{}, false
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
	// Fetch gets a contract that is not in the service, by its id, and returns the file.
	Fetch func(id string) (string, error)
}

// Resolve returns an absolute path for a file referenced by the manifest.
func (s *LoadedService) Resolve(rel string) string { return filepath.Join(s.Dir, rel) }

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
