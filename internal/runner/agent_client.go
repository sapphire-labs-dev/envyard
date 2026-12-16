package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// AgentClient talks to the in-cluster agent.
type AgentClient struct {
	Base string
	http *http.Client
	ctx  context.Context // of the run it is for: its calls end with it
}

// NewAgentClient points at base (e.g. http://127.0.0.1:54321), for a run that ends with ctx.
func NewAgentClient(ctx context.Context, base string) *AgentClient {
	return &AgentClient{Base: strings.TrimRight(base, "/"), http: &http.Client{}, ctx: ctx}
}

// callTimeout is how long the agent has to answer, on top of what it was asked to wait for.
const callTimeout = 60 * time.Second

func (c *AgentClient) do(method, path string, in, out any) error {
	return c.doFor(callTimeout, method, path, in, out)
}

func (c *AgentClient) doFor(timeout time.Duration, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	return c.send(timeout, method, path, body, out)
}

func (c *AgentClient) send(timeout time.Duration, method, path string, body io.Reader, out any) error {
	ctx, cancel := context.WithTimeout(c.ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.Base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("agent: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		var e agentapi.ErrorBody
		_ = json.NewDecoder(resp.Body).Decode(&e)
		if e.Error == "" {
			e.Error = resp.Status + " (is the agent up to date? run without --skip-deploy)"
		}
		path, _, _ = strings.Cut(path, "?")
		return fmt.Errorf("agent %s %s: %s", method, path, e.Error)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

// HTTP makes the agent call a service inside the cluster.
func (c *AgentClient) HTTP(a agentapi.HTTPAction) (agentapi.HTTPResult, error) {
	var r agentapi.HTTPResult
	err := c.doFor(a.Timeout()+callTimeout, http.MethodPost, "/http", a, &r)
	return r, err
}

// Produce publishes a message to a topic.
func (c *AgentClient) Produce(a agentapi.ProduceAction) error {
	return c.do(http.MethodPost, "/kafka/produce", a, nil)
}

// KafkaMocks replaces the Kafka mocks. When it returns, they are listening.
func (c *AgentClient) KafkaMocks(mocks []agentapi.KafkaMock) error {
	return c.do(http.MethodPost, "/kafka/mocks", agentapi.KafkaMocksRequest{Mocks: mocks}, nil)
}

// Mark snapshots the end of the topics: Messages only returns what is published afterwards.
func (c *AgentClient) Mark(topics []string) error {
	return c.do(http.MethodPost, "/kafka/mark", agentapi.MarkRequest{Topics: topics}, nil)
}

// CreateTopics creates topics (topic -> partitions) and returns what could not be as requested.
func (c *AgentClient) CreateTopics(topics map[string]int) ([]string, error) {
	var r agentapi.TopicsResult
	err := c.do(http.MethodPost, "/kafka/topics", agentapi.TopicsRequest{Topics: topics}, &r)
	return r.Warnings, err
}

// RegisterSchema adds the schema of a topic's messages to the Schema Registry.
func (c *AgentClient) RegisterSchema(topic string, s agentapi.Schema) error {
	return c.do(http.MethodPost, "/kafka/schema", agentapi.SchemaRequest{Topic: topic, Schema: s}, nil)
}

// RawTopics says which topics have messages without a registry header, instead of those of the last call.
func (c *AgentClient) RawTopics(topics map[string]agentapi.Schema) error {
	return c.do(http.MethodPost, "/kafka/raw", agentapi.RawRequest{Topics: topics}, nil)
}

// CreateQueues creates SQS queues that do not exist yet.
func (c *AgentClient) CreateQueues(queues []string) error {
	return c.do(http.MethodPost, "/sqs/queues", agentapi.QueuesRequest{Queues: queues}, nil)
}

// CreateDefinitions creates the exchanges, queues and bindings of a RabbitMQ definitions file.
func (c *AgentClient) CreateDefinitions(d agentapi.Definitions) error {
	return c.do(http.MethodPost, "/rabbitmq/definitions", d, nil)
}

// Send publishes a message to RabbitMQ or SQS.
func (c *AgentClient) Send(broker string, a agentapi.ProduceAction) error {
	return c.do(http.MethodPost, "/brokers/"+broker+"/send", a, nil)
}

// MarkBroker makes Sent return only what is published from now on.
func (c *AgentClient) MarkBroker(broker string) error {
	return c.do(http.MethodPost, "/brokers/"+broker+"/mark", nil, nil)
}

// Sent returns everything published to RabbitMQ or SQS since the mark.
func (c *AgentClient) Sent(broker string) ([]agentapi.Message, error) {
	var m []agentapi.Message
	err := c.do(http.MethodGet, "/brokers/"+broker+"/messages", nil, &m)
	return m, err
}

// PendingConsumers returns which consumers of Kafka or RabbitMQ are not reading their topic yet, with the reason.
func (c *AgentClient) PendingConsumers(broker string, consumers []agentapi.Consumer) ([]string, error) {
	var r agentapi.ConsumersResult
	err := c.do(http.MethodPost, "/"+broker+"/consumers", agentapi.ConsumersRequest{Consumers: consumers}, &r)
	return r.Pending, err
}

// WaitConsumers waits until every consumer is reading its topic and returns those that are not by then.
// Being ready for Kubernetes is not enough: a service joins its group seconds later, and one that starts at
// the latest offset loses whatever is published before that.
func WaitConsumers(ctx context.Context, pending func() ([]string, error), timeout, poll time.Duration) ([]string, error) {
	deadline := time.Now().Add(timeout)
	ready := 0
	for {
		left, err := pending()
		if err != nil {
			return nil, err
		}
		if len(left) == 0 {
			// The client resolves its start offset right after the assignment: see it ready twice.
			if ready++; ready == 2 {
				return nil, nil
			}
		} else {
			ready = 0
			if time.Now().After(deadline) {
				return left, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(poll):
		}
	}
}

// Messages returns the messages published to a topic since the last Mark.
func (c *AgentClient) Messages(topic string) ([]agentapi.Message, error) {
	var m []agentapi.Message
	err := c.do(http.MethodGet, "/kafka/messages?topic="+url.QueryEscape(topic), nil, &m)
	return m, err
}

// Records returns the requests the proxy of a service received.
func (c *AgentClient) Records(service string) ([]agentapi.Record, error) {
	var r []agentapi.Record
	err := c.do(http.MethodGet, "/records?service="+url.QueryEscape(service), nil, &r)
	return r, err
}

// Clear empties the recordings of the proxies of some services.
func (c *AgentClient) Clear(services []string) error {
	return c.do(http.MethodPost, "/records/clear", agentapi.ClearRequest{Services: services}, nil)
}

// WithContext is the same agent for another context, as http.Request has it.
func (c *AgentClient) WithContext(ctx context.Context) *AgentClient {
	out := *c
	out.ctx = ctx
	return &out
}

// WaitHealthy waits until the agent answers.
func (c *AgentClient) WaitHealthy(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(c.ctx, timeout)
	defer cancel()
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.Base+"/health", nil)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return model.Errorf("agent at %s is not healthy", c.Base)
		case <-time.After(300 * time.Millisecond):
		}
	}
}

// Stubs replaces the Mock answers of the proxy of a service.
func (c *AgentClient) Stubs(service string, stubs []agentapi.Stub) error {
	return c.do(http.MethodPost, "/stubs", agentapi.StubsRequest{Service: service, Stubs: stubs}, nil)
}

// SQL runs a statement or a query on a database.
func (c *AgentClient) SQL(req agentapi.SQLRequest) (agentapi.SQLResult, error) {
	var r agentapi.SQLResult
	err := c.do(http.MethodPost, "/sql", req, &r)
	return r, err
}

// Mongo runs a command or a query on a MongoDB database.
func (c *AgentClient) Mongo(req agentapi.MongoRequest) (agentapi.MongoResult, error) {
	var r agentapi.MongoResult
	err := c.do(http.MethodPost, "/mongo", req, &r)
	return r, err
}

// Reach waits until these host:port take connections from inside the cluster.
func (c *AgentClient) Reach(addresses []string) error {
	return c.do(http.MethodPost, "/reach", agentapi.ReachRequest{Addresses: addresses}, nil)
}

// SetUpConsul writes the keys and registers the services of the flow.
func (c *AgentClient) SetUpConsul(req agentapi.ConsulRequest) error {
	return c.do(http.MethodPost, "/consul", req, nil)
}

// CreateBuckets creates S3 buckets that do not exist yet.
func (c *AgentClient) CreateBuckets(buckets []string) error {
	return c.do(http.MethodPost, "/s3/buckets", agentapi.BucketsRequest{Buckets: buckets}, nil)
}

// MarkBuckets makes Objects return only what is written from now on.
func (c *AgentClient) MarkBuckets(buckets []string) error {
	return c.do(http.MethodPost, "/s3/mark", agentapi.BucketsRequest{Buckets: buckets}, nil)
}

// PutObject writes an S3 object.
func (c *AgentClient) PutObject(o agentapi.PutObject) error {
	return c.do(http.MethodPost, "/s3/put", o, nil)
}

// PutFile writes a file as an S3 object, without having all of it in memory.
func (c *AgentClient) PutFile(o agentapi.PutObject, file string) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	what, err := json.Marshal(o)
	if err != nil {
		return err
	}
	return c.send(agentapi.FileTimeout+callTimeout, http.MethodPost, "/s3/file?object="+url.QueryEscape(string(what)), f, nil)
}

// Objects returns the objects written since the mark; key may have * for any text.
func (c *AgentClient) Objects(bucket, key string) ([]agentapi.Object, error) {
	var r agentapi.ObjectsResult
	err := c.do(http.MethodPost, "/s3/objects", agentapi.ObjectsRequest{Bucket: bucket, Key: key}, &r)
	return r.Objects, err
}

// Redis runs a command or reads some keys.
func (c *AgentClient) Redis(req agentapi.RedisRequest) (agentapi.RedisResult, error) {
	var r agentapi.RedisResult
	err := c.do(http.MethodPost, "/redis", req, &r)
	return r, err
}

// Fault replaces what is wrong with a service.
func (c *AgentClient) Fault(service string, f agentapi.Fault) error {
	return c.do(http.MethodPost, "/fault", agentapi.FaultRequest{Service: service, Fault: f}, nil)
}

// Activity says whether the flow is doing something.
func (c *AgentClient) Activity(req agentapi.ActivityRequest) (agentapi.Activity, error) {
	var r agentapi.Activity
	err := c.do(http.MethodPost, "/activity", req, &r)
	return r, err
}

// Seeded returns the tables that have rows, by database.
func (c *AgentClient) Seeded(databases []string) (map[string][]string, error) {
	var r agentapi.SeededResult
	err := c.do(http.MethodPost, "/seeded", agentapi.SeededRequest{Databases: databases}, &r)
	return r.Tables, err
}

// Reset cleans databases, Redis and Kafka consumer lag.
func (c *AgentClient) Reset(req agentapi.ResetRequest) (res agentapi.ResetResult, err error) {
	err = c.doFor(agentapi.ResetMessagesTimeout+agentapi.ResetTimeout+callTimeout, http.MethodPost, "/reset", req, &res)
	return res, err
}
