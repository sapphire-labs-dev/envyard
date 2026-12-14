// Package runtime is what Envyard runs inside the cluster: a recording proxy in front of every real
// service and an agent that performs actions and collects observations for `envyard test`.
package runtime

import (
	"encoding/json"
	"time"
)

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

// Record is one HTTP exchange seen by a proxy.
type Record struct {
	Seq         int64     `json:"seq"`
	Time        time.Time `json:"time"`
	Method      string    `json:"method"`
	Path        string    `json:"path"` // including query string
	RemoteIP    string    `json:"remoteIP"`
	Caller      string    `json:"caller,omitempty"` // filled by the agent from the pod IP
	Status      int       `json:"status"`
	RequestBody string    `json:"requestBody,omitempty"`
	RequestCut  bool      `json:"requestCut,omitempty"` // RequestBody is only the start of it
	// RequestHeaders has repeated headers joined with ", ".
	RequestHeaders map[string]string `json:"requestHeaders,omitempty"`
	ResponseBody   string            `json:"responseBody,omitempty"`
	Error          string            `json:"error,omitempty"`
	Stubbed        bool              `json:"stubbed,omitempty"` // answered by a Mock line, not forwarded
}

// HTTPAction asks the agent to call a service inside the cluster.
type HTTPAction struct {
	Service string            `json:"service"`
	Port    int               `json:"port"`
	Method  string            `json:"method"`
	Path    string            `json:"path"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
	// TimeoutMS is how long to wait for the response; 0 means DefaultHTTPTimeout.
	TimeoutMS int64 `json:"timeoutMs,omitempty"`
}

// DefaultHTTPTimeout is how long an HTTPAction waits for the response unless it says otherwise.
const DefaultHTTPTimeout = 30 * time.Second

// Timeout is how long the action waits for the response.
func (a HTTPAction) Timeout() time.Duration {
	if a.TimeoutMS > 0 {
		return time.Duration(a.TimeoutMS) * time.Millisecond
	}
	return DefaultHTTPTimeout
}

// HTTPResult is the response of an HTTPAction.
type HTTPResult struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body"`
}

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
	Value   json.RawMessage   `json:"value"`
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

	fromIP string
}

// ClearRequest empties the recordings of some services' proxies.
type ClearRequest struct {
	Services []string `json:"services"`
}

// ErrorBody is returned with non-2xx statuses by the agent and proxies.
type ErrorBody struct {
	Error string `json:"error"`
}

// Stub makes a proxy answer a request itself instead of forwarding it (Mock lines of a scenario).
type Stub struct {
	Method  string            `json:"method"`
	Path    string            `json:"path"` // with a query string, it must match exactly; without, any query matches
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
}

// StubsRequest replaces the stubs of a service's proxy (an empty list removes them).
type StubsRequest struct {
	Service string `json:"service"`
	Stubs   []Stub `json:"stubs"`
}

// SQLRequest runs a statement on a database; Query returns rows.
type SQLRequest struct {
	URL    string `json:"url"` // postgres://, mysql:// or crate://user:pass@host:port/db
	SQL    string `json:"sql"`
	Query  bool   `json:"query"`
	Script bool   `json:"script,omitempty"` // many statements, separated by semicolons; not for MySQL
}

// SQLResult holds the rows of a query (column -> value) or the affected row count.
type SQLResult struct {
	Rows     []map[string]any `json:"rows,omitempty"`
	Affected int64            `json:"affected"`
}

// MongoRequest reads the documents of a collection or, without one, runs a command on the database.
type MongoRequest struct {
	URL        string `json:"url"` // mongodb://host:port/db
	Collection string `json:"collection,omitempty"`
	Document   string `json:"document,omitempty"` // Extended JSON: the filter (default: all) or the command
}

// MongoResult holds the documents found, as JSON.
type MongoResult struct {
	Documents []json.RawMessage `json:"documents"`
}

// BucketsRequest names S3 buckets: to create them, or to remember what they have (later reads only return what
// changed after that).
type BucketsRequest struct {
	Buckets []string `json:"buckets"`
}

// PutObject writes an object.
type PutObject struct {
	Bucket      string            `json:"bucket"`
	Key         string            `json:"key"`
	Body        string            `json:"body"` // see ObjectText
	ContentType string            `json:"contentType"`
	Headers     map[string]string `json:"headers,omitempty"` // Content-Type and x-amz-meta-*
}

// ObjectsRequest asks for the objects written since the mark. Key may have * for any text.
type ObjectsRequest struct {
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
}

// ObjectsResult holds the objects found, oldest first.
type ObjectsResult struct {
	Objects []Object `json:"objects"`
}

// Object is an S3 object as the agent read it.
type Object struct {
	Key     string            `json:"key"`
	Body    string            `json:"body"`            // text, or base64:... when it is not
	Error   string            `json:"error,omitempty"` // why Body was not read
	Headers map[string]string `json:"headers"`         // Content-Type and x-amz-meta-*
	Mine    bool              `json:"mine,omitempty"`  // Envyard wrote it, not a service
	Time    time.Time         `json:"time"`
}

// ResetRequest cleans state without recreating anything.
type ResetRequest struct {
	Databases []string       `json:"databases,omitempty"` // URLs: every table or collection is emptied
	S3        bool           `json:"s3,omitempty"`        // delete every object
	Redis     string         `json:"redis,omitempty"`     // host:port: FLUSHALL
	Kafka     bool           `json:"kafka"`               // wait until every consumer group has no lag
	RabbitMQ  []string       `json:"rabbitmq,omitempty"`  // queues to purge
	SQS       bool           `json:"sqs,omitempty"`       // purge every queue
	Consul    *ConsulRequest `json:"consul,omitempty"`    // back to these keys
}

// ReachRequest waits until these host:port take connections.
type ReachRequest struct {
	Addresses []string `json:"addresses"`
}

// ConsulRequest has the keys of Consul when a flow starts, with their values.
type ConsulRequest struct {
	KV map[string][]byte `json:"kv"`
}
