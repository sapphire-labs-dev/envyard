package infra

import (
	"fmt"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type rabbitmq struct{}

const (
	rabbitHost     = model.RabbitMQ
	rabbitPort     = 5672
	rabbitUser     = "envyard"
	rabbitPassword = "envyard"

	// RabbitURL is the in-cluster address of the RabbitMQ capability. It has no path: for some clients "/" would be a
	// virtual host without a name.
	RabbitURL = "amqp://envyard:envyard@rabbitmq:5672"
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
		"url":      RabbitURL,
	}
}

// Resources run RabbitMQ with its tracer on: it copies every published message to an exchange that the agent reads.
func (rabbitmq) Resources([]string) []k8s.Object {
	c := container(rabbitHost, "rabbitmq:4.1-alpine", rabbitPort,
		map[string]string{"RABBITMQ_DEFAULT_USER": rabbitUser, "RABBITMQ_DEFAULT_PASS": rabbitPassword}, nil, "512Mi")
	c["startupProbe"] = k8s.Object{
		"exec":          k8s.Object{"command": []string{"rabbitmqctl", "-q", "trace_on"}},
		"periodSeconds": 2, "timeoutSeconds": 30, "failureThreshold": 60,
	}
	return []k8s.Object{
		k8s.Deployment(rabbitHost, "infra", rabbitHost, c, nil, nil),
		k8s.Service(rabbitHost, "infra", rabbitHost, rabbitPort, rabbitPort, 0),
	}
}

type sqs struct{}

const (
	// SQSHost and SQSPort are where the services find the SQS capability.
	SQSHost = model.SQS
	SQSPort = 9324
	// SQSURL is its in-cluster address.
	SQSURL = "http://sqs:9324"

	// node-address is what the queue URLs it gives begin with: many SDKs call them.
	sqsConfig = `include classpath("application.conf")
node-address { protocol = http, host = "sqs", port = 9324, context-path = "" }
rest-sqs { enabled = true, bind-port = 9324, bind-hostname = "0.0.0.0", sqs-limits = strict }
rest-stats { enabled = false }
`
)

func (sqs) Name() string { return model.SQS }

func (sqs) OutputNames() []string {
	return []string{"accessKey", "host", "port", "queuesUrl", "region", "secretKey", "url"}
}

func (sqs) Outputs(string, string) map[string]string {
	return map[string]string{
		"host":      SQSHost,
		"port":      fmt.Sprint(SQSPort),
		"url":       SQSURL,
		"queuesUrl": SQSURL + "/000000000000", // "{{queuesUrl}}/name" is the URL of a queue
		"accessKey": "envyard",
		"secretKey": "envyard-secret",
		"region":    "us-east-1",
	}
}

// Resources run ElasticMQ. The agent creates the queues.
func (sqs) Resources([]string) []k8s.Object {
	c := container(SQSHost, "softwaremill/elasticmq-native:1.7.1", SQSPort, nil, nil, "128Mi")
	c["volumeMounts"] = []any{k8s.Object{"name": "config", "mountPath": "/opt/elasticmq.conf", "subPath": "elasticmq.conf"}}
	return []k8s.Object{
		k8s.ConfigMap("sqs-config", "infra", map[string]string{"elasticmq.conf": sqsConfig}),
		k8s.Deployment(SQSHost, "infra", SQSHost, c,
			[]any{k8s.Object{"name": "config", "configMap": k8s.Object{"name": "sqs-config"}}}, nil),
		k8s.Service(SQSHost, "infra", SQSHost, SQSPort, SQSPort, 0),
	}
}
