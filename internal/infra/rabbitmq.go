package infra

import (
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type rabbitmq struct{}

const (
	rabbitHost     = model.RabbitMQ
	rabbitPort     = 5672
	rabbitUser     = "envyard"
	rabbitPassword = "envyard"

	// rabbitURL is the in-cluster address of the RabbitMQ capability. It has no path: for some clients "/" would be a
	// virtual host without a name.
	rabbitURL = "amqp://envyard:envyard@rabbitmq:5672"
)

func (rabbitmq) Name() string { return model.RabbitMQ }

func (rabbitmq) OutputNames() []string {
	return []string{"host", "password", "port", "url", "username", "vhost"}
}

func (rabbitmq) Outputs(string, string) map[string]string {
	return map[string]string{
		"host":     rabbitHost,
		"port":     fmt.Sprint(rabbitPort),
		"username": rabbitUser,
		"password": rabbitPassword,
		"vhost":    "/",
		"url":      rabbitURL,
	}
}

// Resources run RabbitMQ with its tracer on: it copies every published message to an exchange that the agent reads.
func (rabbitmq) Resources([]string) []k8s.Object {
	c := container(rabbitHost, "rabbitmq:4.1-alpine", rabbitPort,
		map[string]string{"RABBITMQ_DEFAULT_USER": rabbitUser, "RABBITMQ_DEFAULT_PASS": rabbitPassword}, nil, "512Mi")
	c["startupProbe"] = k8s.Object{
		// as root, rabbitmqctl would make the cookie before RabbitMQ does, and RabbitMQ could not read it
		"exec":          k8s.Object{"command": []string{"sh", "-c", "[ -e /var/lib/rabbitmq/.erlang.cookie ] && rabbitmqctl -q trace_on"}},
		"periodSeconds": 2, "timeoutSeconds": 30, "failureThreshold": 60,
	}
	return []k8s.Object{
		k8s.Deployment(rabbitHost, "infra", rabbitHost, c, nil, nil),
		k8s.Service(rabbitHost, "infra", rabbitHost, rabbitPort, rabbitPort, 0),
	}
}

// AgentEnv tells the agent where the broker is.
func (rabbitmq) AgentEnv(Flow) map[string]string { return map[string]string{"RABBITMQ": rabbitURL} }

// ContentName is what it has.
func (rabbitmq) ContentName() string { return "queues" }

// Contents are the queues that the services read.
func (rabbitmq) Contents(services []*model.LoadedService) []string {
	var out []string
	for _, s := range services {
		for _, c := range s.Manifest.Consumes {
			if c.RabbitMQ != "" {
				out = append(out, c.RabbitMQ)
			}
		}
	}
	return out
}

// Prepare creates the exchanges, queues and bindings of the definitions files.
func (rabbitmq) Prepare(agent Agent, f Flow) error {
	for _, s := range f.Real {
		file := s.Manifest.Requires.Infra[model.RabbitMQ].Definitions
		if file == "" {
			continue
		}
		d, err := readDefinitions(s, file)
		if err == nil {
			err = agent.CreateDefinitions(*d)
		}
		if err != nil {
			return model.Errorf("%s: %s: %v", s.Name, file, err)
		}
		f.Say("rabbitmq: %d exchange(s), %d queue(s) and %d binding(s) of %s", len(d.Exchanges), len(d.Queues), len(d.Bindings), s.Name)
	}
	return nil
}

// Reset empties the queues that the services read.
func (rabbitmq) Reset(f Flow, req *agentapi.ResetRequest) error {
	req.RabbitMQ = f.Contents
	return nil
}

// Check reads the definitions file.
func (rabbitmq) Check(s *model.LoadedService, req model.InfraRequirement) []string {
	if req.Definitions == "" {
		return nil
	}
	_, err := readDefinitions(s, req.Definitions)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return []string{"requires.infra.rabbitmq.definitions file not found: " + req.Definitions}
	case err != nil:
		return []string{fmt.Sprintf("requires.infra.rabbitmq.definitions: %s: %v", req.Definitions, err)}
	}
	return nil
}

func readDefinitions(s *model.LoadedService, file string) (*agentapi.Definitions, error) {
	b, err := os.ReadFile(s.Resolve(file))
	if err != nil {
		return nil, err
	}
	return agentapi.ParseDefinitions(b)
}
