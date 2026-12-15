package infra

import (
	"fmt"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type kafka struct{}

const (
	kafkaHost = "kafka"
	kafkaPort = 9092

	registryPort = 8081

	redpandaImage = "docker.redpanda.com/redpandadata/redpanda:v24.2.7"

	// registryURL is the in-cluster address of the Schema Registry that comes with the Kafka capability.
	registryURL = "http://kafka:8081"
)

func (kafka) Name() string { return "kafka" }
func (kafka) OutputNames() []string {
	return []string{"bootstrapServers", "host", "port", "schemaRegistryUrl"}
}

func (kafka) Outputs(string, string) map[string]string {
	return map[string]string{
		"bootstrapServers":  fmt.Sprintf("%s:%d", kafkaHost, kafkaPort),
		"host":              kafkaHost,
		"port":              fmt.Sprint(kafkaPort),
		"schemaRegistryUrl": registryURL,
	}
}

func (kafka) Resources([]string) []k8s.Object {
	args := []string{
		"redpanda", "start",
		"--mode", "dev-container",
		"--smp", "1",
		"--memory", "512M",
		"--kafka-addr", fmt.Sprintf("PLAINTEXT://0.0.0.0:%d", kafkaPort),
		"--advertise-kafka-addr", fmt.Sprintf("PLAINTEXT://%s:%d", kafkaHost, kafkaPort),
		"--schema-registry-addr", fmt.Sprintf("0.0.0.0:%d", registryPort),
	}
	c := container(kafkaHost, redpandaImage, kafkaPort, nil, args, "768Mi")
	svc := k8s.Service(kafkaHost, "infra", kafkaHost, kafkaPort, kafkaPort, 0)
	spec := svc["spec"].(k8s.Object)
	spec["ports"] = append(spec["ports"].([]any),
		k8s.Object{"name": "registry", "port": registryPort, "targetPort": registryPort})
	return []k8s.Object{k8s.Deployment(kafkaHost, "infra", kafkaHost, c, nil, nil), svc}
}

// AgentEnv tells the agent where the brokers and the registry are.
func (kafka) AgentEnv(Flow) map[string]string {
	return map[string]string{"KAFKA": fmt.Sprintf("%s:%d", kafkaHost, kafkaPort), "SCHEMA_REGISTRY": registryURL}
}

// Prepare registers the schemas and creates the topics: a service that gets there first would create them with the
// defaults of the broker.
func (kafka) Prepare(agent Agent, f Flow) error {
	for _, topic := range f.Schemas.Topics {
		// one that the registry refuses is only a warning: the flow may not use it
		schema, err := f.Schemas.Of(topic)
		if err == nil && (schema == nil || schema.Raw) {
			continue // its messages are JSON, or have no registry
		}
		if err == nil {
			err = agent.RegisterSchema(topic, *schema)
		}
		if err != nil {
			f.Say("warning: the schema of %s was not registered: %v", topic, err)
			continue
		}
		f.Say("schema %s-value", topic)
	}
	if len(f.Topics) == 0 {
		return nil
	}
	warnings, err := agent.CreateTopics(f.Topics)
	if err != nil {
		return err
	}
	for _, t := range model.SortedKeys(f.Topics) {
		f.Say("topic %s (%d partition(s))", t, f.Topics[t])
	}
	for _, w := range warnings {
		f.Say("warning: %s", w)
	}
	return nil
}

// Reset waits until the services have read what is there.
func (kafka) Reset(_ Flow, req *agentapi.ResetRequest) error {
	req.Kafka = true
	return nil
}
