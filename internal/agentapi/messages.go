package agentapi

import (
	"encoding/json"
	"time"
)

// Types of Schema, as the Schema Registry calls them.
const (
	Avro     = "AVRO"
	Protobuf = "PROTOBUF"
)

// Schema is the schema of the messages of a topic.
type Schema struct {
	Type    string `json:"type"`
	Text    string `json:"text"`
	Message string `json:"message,omitempty"` // Protobuf: which message of the file; default: the first one
	// Files are those that Text imports (Protobuf), each after its own imports, and Imports the names it uses.
	Files   []SchemaFile `json:"files,omitempty"`
	Imports []string     `json:"imports,omitempty"`
	// Raw messages have no registry header: they are only the encoded value.
	Raw bool `json:"raw,omitempty"`
}

// SchemaFile is a schema that others import by its name.
type SchemaFile struct {
	Name    string   `json:"name"`
	Text    string   `json:"text"`
	Imports []string `json:"imports,omitempty"`
}

// ProduceAction publishes a message.
type ProduceAction struct {
	Topic   string            `json:"topic"`
	Headers map[string]string `json:"headers,omitempty"` // see headerText
	Value   json.RawMessage   `json:"value,omitempty"`
	Raw     []byte            `json:"raw,omitzero"` // the bytes to send, instead of Value and Schema
	// Schema is what to encode Value with; nil: it is sent as JSON.
	Schema *Schema `json:"schema,omitempty"`
}

// KafkaMock answers messages of a topic on another one. Variables ($name) that Headers and Match capture can be
// used in the reply.
type KafkaMock struct {
	Topic        string            `json:"topic"`
	Headers      map[string]string `json:"headers,omitempty"`
	Match        json.RawMessage   `json:"match,omitempty"` // empty: any message
	ReplyTopic   string            `json:"replyTopic"`
	ReplyHeaders map[string]string `json:"replyHeaders,omitempty"`
	Reply        json.RawMessage   `json:"reply"`
	// ReplySchema is what to encode the reply with; nil: it is sent as JSON.
	ReplySchema *Schema `json:"replySchema,omitempty"`
}

// KafkaMocksRequest replaces the Kafka mocks (an empty list removes them).
type KafkaMocksRequest struct {
	Mocks []KafkaMock `json:"mocks"`
}

// MarkRequest snapshots the end offsets of topics: later reads only return newer messages.
type MarkRequest struct {
	Topics []string `json:"topics"`
}

// SchemaRequest adds the schema of a topic's messages to the Schema Registry.
type SchemaRequest struct {
	Topic  string `json:"topic"`
	Schema Schema `json:"schema"`
}

// RawRequest replaces the topics whose messages have no registry header, with their schemas.
type RawRequest struct {
	Topics map[string]Schema `json:"topics"`
}

// TopicsRequest creates topics (topic -> partitions). Existing ones get the partitions they lack.
type TopicsRequest struct {
	Topics map[string]int `json:"topics"`
}

// TopicsResult tells what could not be as requested.
type TopicsResult struct {
	Warnings []string `json:"warnings,omitempty"`
}

// QueuesRequest creates SQS queues.
type QueuesRequest struct {
	Queues []string `json:"queues"`
}

// Consumer is a topic or a RabbitMQ queue a service reads.
type Consumer struct {
	Service string `json:"service"`
	Topic   string `json:"topic"`
}

// ConsumersRequest asks which of these are not reading yet.
type ConsumersRequest struct {
	Consumers []Consumer `json:"consumers"`
}

// ConsumersResult lists the consumers that are not ready, with the reason.
type ConsumersResult struct {
	Pending []string `json:"pending,omitempty"`
}

// Message is one that the agent saw: a Kafka record, or what was published to RabbitMQ or SQS.
type Message struct {
	Topic     string            `json:"topic"` // or the queue, or "exchange/routing key"
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
	Key       string            `json:"key,omitempty"`
	Value     string            `json:"value"`             // JSON, also when the message is Avro or Protobuf
	Error     string            `json:"error,omitempty"`   // why Value could not be read
	Headers   map[string]string `json:"headers,omitempty"` // see headerText
	Mocked    bool              `json:"mocked,omitempty"`  // published by a Mock line
	From      string            `json:"from,omitempty"`    // the service that published it; Kafka does not tell
	Time      time.Time         `json:"time"`

	// FromIP is the pod that published it, until the agent finds its service.
	FromIP string `json:"-"`
}
