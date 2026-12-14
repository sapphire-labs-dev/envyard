package infra

import (
	"fmt"
	"slices"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// To add a technology, write a file with its Capability, list it in all, and implement those of the interfaces below
// that it needs. The rest of Envyard asks for them with As and knows no technology by name.

// Flow is the part of a flow that a capability works with.
type Flow struct {
	Contents []string               // its databases, buckets or queues (see Container)
	Real     []*model.LoadedService // the services that run for real
	Services []*model.LoadedService // all of them, with the mocks
	Topics   map[string]int         // of Kafka -> partitions
	Schemas  Schemas
	Secrets  func(string) string // puts the values of the secrets in a text
	Log      func(string)
}

// Schemas are the contracts of the messages of some topics.
type Schemas struct {
	Topics []string
	Of     func(topic string) (*agentapi.Schema, error) // nil: they are JSON
}

// Say tells the user what was done.
func (f Flow) Say(format string, a ...any) { f.Log(fmt.Sprintf(format, a...)) }

// Agent is what the capabilities ask of the agent in the cluster.
type Agent interface {
	CreateBuckets(buckets []string) error
	CreateDefinitions(agentapi.Definitions) error
	CreateQueues(queues []string) error
	CreateTopics(topics map[string]int) (warnings []string, err error)
	RegisterSchema(topic string, s agentapi.Schema) error
	SetUpConsul(agentapi.ConsulRequest) error
	SQL(agentapi.SQLRequest) (agentapi.SQLResult, error)
}

// Preparer is up before the services start, and creates what they expect to find there.
type Preparer interface {
	Prepare(Agent, Flow) error
}

// Resetter adds to a reset what it has to clean.
type Resetter interface {
	Reset(Flow, *agentapi.ResetRequest) error
}

// Container has something for each service: databases, buckets or queues.
type Container interface {
	// Contents is what it has for some services. It is needed when there is any, even if no service asks for it.
	Contents(services []*model.LoadedService) []string
}

// Checker says what is wrong with what a service asks for.
type Checker interface {
	Check(s *model.LoadedService, req model.InfraRequirement) []string
}

// AllChecker says where the services that ask for it do not agree.
type AllChecker interface {
	CheckAll(services []*model.LoadedService) []string
}

// AgentUser is used by the agent, which finds it through these variables.
type AgentUser interface {
	AgentEnv(Flow) map[string]string
}

// Fronted has something between the services and itself.
type Fronted interface {
	Front() Front
}

// Front answers at Host:Port in the place of a capability: the agent, at AgentPort, or else a recording proxy.
type Front struct {
	Host      string
	Port      int
	AgentPort int
	Record    string // which requests the proxy records
}

// As finds an optional interface of a capability, also when the workspace changed its image.
func As[T any](c Capability) (T, bool) {
	if w, ok := c.(custom); ok {
		c = w.Capability
	}
	t, ok := c.(T)
	return t, ok
}

// ContentName is how to call what a capability has.
func ContentName(name string) string {
	if c, ok := all[name].(interface{ ContentName() string }); ok {
		return c.ContentName()
	}
	return "databases"
}

// Needed lists the built-in capabilities that the services ask for or use, with their contents.
func Needed(services []*model.LoadedService) map[string][]string {
	out := map[string][]string{}
	for _, s := range services {
		for name := range s.Manifest.Requires.Infra {
			out[name] = nil
		}
	}
	for name, c := range all {
		if h, ok := As[Container](c); ok {
			if contents := h.Contents(services); len(contents) > 0 {
				slices.Sort(contents)
				out[name] = slices.Compact(contents)
			}
		}
	}
	return out
}

func databasesOf(name string, services []*model.LoadedService) []string {
	var out []string
	for _, s := range services {
		if req, ok := s.Manifest.Requires.Infra[name]; ok {
			out = append(out, DatabaseName(s.Name, req.Database))
		}
	}
	return out
}
