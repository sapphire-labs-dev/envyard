package infra

import (
	"fmt"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
)

// variant is the capability for the image that the workspace chooses: another product that speaks the same protocol is
// started in its own way.
func variant(c Capability, image string) Capability {
	switch c.(type) {
	case kafka:
		if strings.Contains(image, "apache/kafka") || strings.Contains(image, "cp-kafka") {
			return apacheKafka{}
		}
	case mysql:
		if strings.Contains(image, "mariadb") {
			return mariadb{}
		}
	}
	return c
}

// apacheKafka is Kafka itself (the images of Apache and of Confluent), in one node. It has no Schema Registry: the one of
// Redpanda goes next to it.
type apacheKafka struct{ kafka }

const (
	schemasHost = "schema-registry"
	schemasURL  = "http://schema-registry:8081"
)

func (k apacheKafka) Outputs(service, database string) map[string]string {
	out := k.kafka.Outputs(service, database)
	out["schemaRegistryUrl"] = schemasURL
	return out
}

func (k apacheKafka) AgentEnv(f Flow) map[string]string {
	out := k.kafka.AgentEnv(f)
	out["SCHEMA_REGISTRY"] = schemasURL
	return out
}

func (apacheKafka) Resources([]string) []k8s.Object {
	c := container(kafkaHost, "apache/kafka:3.9.1", kafkaPort, map[string]string{
		"CLUSTER_ID":                                     "envyard-envyard-envyar", // 22 characters, as Kafka wants
		"KAFKA_NODE_ID":                                  "1",
		"KAFKA_PROCESS_ROLES":                            "broker,controller",
		"KAFKA_LISTENERS":                                fmt.Sprintf("PLAINTEXT://:%d,CONTROLLER://:9093", kafkaPort),
		"KAFKA_ADVERTISED_LISTENERS":                     fmt.Sprintf("PLAINTEXT://%s:%d", kafkaHost, kafkaPort),
		"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
		"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
		"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
		"KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS":             "1",
		"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
		"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
		"KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS":     "1",
		"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
		"KAFKA_HEAP_OPTS":                                "-Xms256m -Xmx512m",
	}, nil, "1Gi")
	r := container(schemasHost, redpandaImage, registryPort, nil, []string{
		"redpanda", "start", "--mode", "dev-container", "--smp", "1", "--memory", "256M",
		"--kafka-addr", "PLAINTEXT://127.0.0.1:9092", "--advertise-kafka-addr", "PLAINTEXT://127.0.0.1:9092",
		"--schema-registry-addr", fmt.Sprintf("0.0.0.0:%d", registryPort),
	}, "512Mi")
	return []k8s.Object{
		k8s.Deployment(kafkaHost, "infra", kafkaHost, c, nil, nil),
		k8s.Service(kafkaHost, "infra", kafkaHost, kafkaPort, kafkaPort, 0),
		k8s.Deployment(schemasHost, "infra", schemasHost, r, nil, nil),
		k8s.Service(schemasHost, "infra", schemasHost, registryPort, registryPort, 0),
	}
}

// mariadb takes the settings of MySQL, but has its own JDBC driver.
type mariadb struct{ mysql }

func (m mariadb) Outputs(service, database string) map[string]string {
	out := m.mysql.Outputs(service, database)
	out["jdbcUrl"] = fmt.Sprintf("jdbc:mariadb://%s:%d/%s", myHost, myPort, out["database"])
	return out
}
