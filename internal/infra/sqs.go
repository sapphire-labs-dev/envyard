package infra

import (
	"fmt"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type sqs struct{}

const (
	// sqsHost and sqsPort are where the services find the SQS capability.
	sqsHost = model.SQS
	sqsPort = 9324
	// sqsURL is its in-cluster address.
	sqsURL = "http://sqs:9324"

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
		"host":      sqsHost,
		"port":      fmt.Sprint(sqsPort),
		"url":       sqsURL,
		"queuesUrl": sqsURL + "/000000000000", // "{{queuesUrl}}/name" is the URL of a queue
		"accessKey": "envyard",
		"secretKey": "envyard-secret",
		"region":    "us-east-1",
	}
}

// Resources run ElasticMQ. The agent creates the queues.
func (sqs) Resources([]string) []k8s.Object {
	c := container(sqsHost, "softwaremill/elasticmq-native:1.7.1", sqsPort, nil, nil, "128Mi")
	c["volumeMounts"] = []any{k8s.Object{"name": "config", "mountPath": "/opt/elasticmq.conf", "subPath": "elasticmq.conf"}}
	return []k8s.Object{
		k8s.ConfigMap("sqs-config", "infra", map[string]string{"elasticmq.conf": sqsConfig}),
		k8s.Deployment(sqsHost, "infra", sqsHost, c,
			[]any{k8s.Object{"name": "config", "configMap": k8s.Object{"name": "sqs-config"}}}, nil),
		k8s.Service(sqsHost, "infra", sqsHost, sqsPort, sqsPort, 0),
	}
}

// AgentEnv tells the agent where the queues are.
func (sqs) AgentEnv(Flow) map[string]string { return map[string]string{"SQS": sqsURL} }

// Front is a proxy that tells which messages were sent.
func (sqs) Front() Front { return Front{Host: sqsHost, Port: sqsPort, Record: "sqs"} }

// ContentName is what it has.
func (sqs) ContentName() string { return "queues" }

// Contents are the queues that the services read and write.
func (sqs) Contents(services []*model.LoadedService) []string {
	var out []string
	for _, s := range services {
		for _, c := range s.Manifest.Consumes {
			if c.SQS != "" {
				out = append(out, c.SQS)
			}
		}
		for _, e := range s.Manifest.Provides.Events {
			if e.SQS != "" {
				out = append(out, e.SQS)
			}
		}
	}
	return out
}

// Prepare creates the queues.
func (sqs) Prepare(agent Agent, f Flow) error {
	if len(f.Contents) == 0 {
		return nil
	}
	if err := agent.CreateQueues(f.Contents); err != nil {
		return err
	}
	for _, q := range f.Contents {
		f.Say("queue %s", q)
	}
	return nil
}

// Reset empties every queue.
func (sqs) Reset(_ Flow, req *agentapi.ResetRequest) error {
	req.SQS = true
	return nil
}
