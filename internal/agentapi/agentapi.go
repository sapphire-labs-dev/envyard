// Package agentapi is what the CLI and the agent in the cluster say to each other: the messages of the HTTP API of the
// agent and the formats that both read. It depends on nothing else, so the CLI does not carry the agent.
package agentapi

import "time"

const (
	// AdminPort is where each proxy serves its recordings.
	AdminPort = 9901
	// AgentPort is the agent's HTTP API.
	AgentPort = 8080
	// AgentName is the agent's Deployment/Service name.
	AgentName = "envyard-agent"
	// ImageName is the runtime image (proxy + agent).
	ImageName = "envyard.local/runtime"
)

// ErrorBody is returned with non-2xx statuses by the agent and proxies.
type ErrorBody struct {
	Error string `json:"error"`
}

// ResetRequest cleans state without recreating anything.
type ResetRequest struct {
	Databases []string `json:"databases,omitempty"` // URLs: every table or collection is emptied
	// Keep are the tables of each database to leave as they are; a database that is not here is not emptied. Nil: empty all.
	Keep     map[string][]string `json:"keep,omitempty"`
	S3       bool                `json:"s3,omitempty"`       // delete every object
	Redis    string              `json:"redis,omitempty"`    // host:port: FLUSHALL
	Kafka    bool                `json:"kafka"`              // wait until every consumer group has no lag
	RabbitMQ []string            `json:"rabbitmq,omitempty"` // queues to purge
	SQS      bool                `json:"sqs,omitempty"`      // purge every queue
	Consul   *ConsulRequest      `json:"consul,omitempty"`   // back to these keys
}

// ReachRequest waits until these host:port take connections.
type ReachRequest struct {
	Addresses []string `json:"addresses"`
}

// ResetResult says what a reset waited for.
type ResetResult struct {
	WaitedMS int64    `json:"waitedMs,omitempty"`
	Behind   []string `json:"behind,omitempty"` // the last consumer groups that had messages to read
}

// Waited is how long it took until every message was read.
func (r ResetResult) Waited() time.Duration { return time.Duration(r.WaitedMS) * time.Millisecond }

const (
	// ResetMessagesTimeout is for the messages that wait. It is longer than the 30 s that Kafka Streams takes, by
	// default, to say what it read.
	ResetMessagesTimeout = 45 * time.Second
	// ResetTimeout is for all the rest.
	ResetTimeout = 30 * time.Second
)
