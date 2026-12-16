package runtime

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// Agent runs inside the cluster: it performs scenario actions and reads what happened.
type Agent struct {
	Namespace string
	Kafka     []string // bootstrap servers; empty when the flow has no Kafka
	Registry  string   // Schema Registry URL; empty when there is none

	S3 S3Config

	Rabbit string // AMQP URL; empty when the flow has no RabbitMQ
	SQS    string // URL of the proxy in front of SQS; empty without one

	Consul         string                   // URL of Consul; empty when the flow has none
	ConsulServices []agentapi.ConsulService // those that others can find there

	listPods func(context.Context) ([]pod, error) // a field for the tests

	schemas schemaCache
	objects s3State
	rabbit  rabbitState

	http    *http.Client // proxies' admin API
	actions *http.Client // scenario actions: each one has its own timeout

	mu    sync.Mutex
	marks map[string]map[int32]int64 // topic -> partition -> offset at mark time

	mocks mockSet

	resetMu sync.Mutex // one reset at a time
	lag     lagTracker
}

// NewAgent creates an agent.
func NewAgent(namespace string, kafka []string) *Agent {
	a := &Agent{
		Namespace: namespace,
		Kafka:     kafka,
		http:      &http.Client{Timeout: 30 * time.Second},
		actions: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse // the redirect is the response that a scenario checks
		}},
		marks: map[string]map[int32]int64{},
	}
	a.listPods = a.pods
	return a
}

// Handler is the agent API used by the CLI.
func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /http", a.handleHTTP)
	mux.HandleFunc("POST /kafka/produce", a.handleProduce)
	mux.HandleFunc("POST /kafka/mark", a.handleMark)
	mux.HandleFunc("POST /kafka/topics", a.handleTopics)
	mux.HandleFunc("POST /kafka/schema", a.handleSchema)
	mux.HandleFunc("POST /kafka/raw", a.handleRaw)
	mux.HandleFunc("POST /kafka/mocks", a.handleKafkaMocks)
	mux.HandleFunc("POST /kafka/consumers", a.handleConsumers)
	mux.HandleFunc("GET /kafka/messages", a.handleMessages)
	mux.HandleFunc("GET /records", a.handleRecords)
	mux.HandleFunc("POST /records/clear", a.handleClear)
	mux.HandleFunc("POST /stubs", a.handleStubs)
	mux.HandleFunc("POST /fault", a.handleFault)
	mux.HandleFunc("POST /activity", a.handleActivity)
	mux.HandleFunc("POST /seeded", a.handleSeeded)
	mux.HandleFunc("POST /redis", a.handleRedis)
	mux.HandleFunc("POST /sql", a.handleSQL)
	mux.HandleFunc("POST /mongo", a.handleMongo)
	mux.HandleFunc("POST /s3/buckets", s3Call(a, time.Minute, a.createBuckets))
	mux.HandleFunc("POST /s3/mark", s3Call(a, 15*time.Second, a.markBuckets))
	mux.HandleFunc("POST /s3/put", s3Call(a, 15*time.Second, a.putObject))
	mux.HandleFunc("POST /s3/file", a.handlePutFile)
	mux.HandleFunc("POST /s3/objects", s3Call(a, 15*time.Second, a.changedObjects))
	mux.HandleFunc("POST /rabbitmq/definitions", a.handleDefinitions)
	mux.HandleFunc("POST /rabbitmq/consumers", a.handleRabbitConsumers)
	mux.HandleFunc("POST /sqs/queues", a.handleQueues)
	mux.HandleFunc("POST /consul", a.handleConsul)
	mux.HandleFunc("POST /reach", a.handleReach)
	mux.HandleFunc("POST /brokers/{broker}/send", a.brokerCall(brokerSend))
	mux.HandleFunc("POST /brokers/{broker}/mark", a.brokerCall(brokerMark))
	mux.HandleFunc("GET /brokers/{broker}/messages", a.brokerCall(a.brokerMessages))
	mux.HandleFunc("POST /reset", a.handleReset)
	return mux
}

func fail(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, agentapi.ErrorBody{Error: err.Error()})
}

func decode(r *http.Request, v any) error {
	return json.NewDecoder(r.Body).Decode(v)
}

func (a *Agent) handleHTTP(w http.ResponseWriter, r *http.Request) {
	var act agentapi.HTTPAction
	if err := decode(r, &act); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	url := fmt.Sprintf("http://%s:%d%s", act.Service, act.Port, act.Path)
	var body io.Reader
	if b := agentapi.Content(act.Body, act.Raw); len(b) > 0 {
		body = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(r.Context(), act.Timeout())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, act.Method, url, body)
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	for k, v := range act.Headers {
		if strings.EqualFold(k, "Host") {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := a.actions.Do(req)
	if errors.Is(err, context.DeadlineExceeded) {
		fail(w, http.StatusGatewayTimeout, fmt.Errorf("%s %s: no response after %s", act.Method, url, act.Timeout()))
		return
	}
	if err != nil {
		fail(w, http.StatusBadGateway, fmt.Errorf("%s %s: %w", act.Method, url, err))
		return
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if errors.Is(err, context.DeadlineExceeded) {
		fail(w, http.StatusGatewayTimeout, fmt.Errorf("%s %s: the response did not end after %s", act.Method, url, act.Timeout()))
		return
	}
	if err != nil {
		fail(w, http.StatusBadGateway, fmt.Errorf("%s %s: the response was cut: %w", act.Method, url, err))
		return
	}
	if len(b) > maxResponse {
		fail(w, http.StatusBadGateway, fmt.Errorf("%s %s: the response has more than %d MB", act.Method, url, maxResponse>>20))
		return
	}
	writeJSON(w, http.StatusOK, agentapi.HTTPResult{Status: resp.StatusCode, Headers: flatten(resp.Header), Body: headerText(b)})
}

func (a *Agent) client(opts ...kgo.Opt) (*kgo.Client, error) {
	if len(a.Kafka) == 0 {
		return nil, errors.New("this flow has no Kafka")
	}
	return kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(a.Kafka...), kgo.AllowAutoTopicCreation(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted())}, opts...)...)
}

func (a *Agent) handleProduce(w http.ResponseWriter, r *http.Request) {
	var act agentapi.ProduceAction
	if err := decode(r, &act); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	cl, err := a.client()
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	value := act.Raw
	if value == nil {
		if value, err = a.encode(ctx, act.Topic, act.Schema, act.Value); err != nil {
			fail(w, http.StatusBadRequest, fmt.Errorf("message for %s: %w", act.Topic, err))
			return
		}
	}
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: act.Topic, Headers: recordHeaders(act.Headers), Value: value}).FirstErr(); err != nil {
		fail(w, http.StatusBadGateway, fmt.Errorf("produce to %s: %w", act.Topic, err))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// endOffsets returns the current end offset of every partition of the topics (missing topics are omitted).
func (a *Agent) endOffsets(ctx context.Context, topics []string) (map[string]map[int32]int64, error) {
	return a.offsets(ctx, topics, (*kadm.Client).ListEndOffsets)
}

// stableOffsets are the end offsets without the transactions that are still open.
func (a *Agent) stableOffsets(ctx context.Context, topics []string) (map[string]map[int32]int64, error) {
	return a.offsets(ctx, topics, (*kadm.Client).ListCommittedOffsets)
}

func (a *Agent) offsets(ctx context.Context, topics []string,
	list func(*kadm.Client, context.Context, ...string) (kadm.ListedOffsets, error)) (map[string]map[int32]int64, error) {
	cl, err := a.client()
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ends, err := list(kadm.NewClient(cl), ctx, topics...)
	if err != nil {
		return nil, err
	}
	out := map[string]map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err != nil {
			return // unknown topic: it will start at 0
		}
		if out[o.Topic] == nil {
			out[o.Topic] = map[int32]int64{}
		}
		out[o.Topic][o.Partition] = o.Offset
	})
	return out, nil
}

func (a *Agent) handleMark(w http.ResponseWriter, r *http.Request) {
	var req agentapi.MarkRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	ends, err := a.endOffsets(ctx, req.Topics)
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	a.mu.Lock()
	for _, t := range req.Topics {
		a.marks[t] = ends[t] // nil when the topic does not exist yet: read from the beginning
	}
	a.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// handleMessages returns every message of ?topic= published after the last mark.
func (a *Agent) handleMessages(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	ends, err := a.stableOffsets(ctx, []string{topic})
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	a.mu.Lock()
	marks := a.marks[topic]
	a.mu.Unlock()

	parts := map[int32]span{}
	for p, end := range ends[topic] {
		from := marks[p] // 0 when the partition (or topic) appeared after the mark
		if end > from {
			parts[p] = span{from, end}
		}
	}
	recs, err := a.read(ctx, topic, parts)
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	msgs := []agentapi.Message{}
	for _, rec := range recs {
		value, err := a.decode(ctx, rec.Topic, rec.Value)
		problem := ""
		if err != nil {
			problem = err.Error()
		}
		msgs = append(msgs, agentapi.Message{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset,
			Key: string(rec.Key), Value: value, Error: problem, Headers: headersText(rec.Headers), Time: rec.Timestamp})
	}
	a.mocks.tag(msgs)
	writeJSON(w, http.StatusOK, msgs)
}

// span is a range of offsets of a partition, without its end.
type span struct{ from, end int64 }

// readIdle is how long a read goes on without anything new: the last offsets of a partition may have nothing to give.
const readIdle = 5 * time.Second

// read returns the messages in some ranges of a topic. Those of a transaction that was rolled back, or that is still
// open, are not there: no consumer gets them.
func (a *Agent) read(ctx context.Context, topic string, parts map[int32]span) ([]*kgo.Record, error) {
	if len(parts) == 0 {
		return nil, nil
	}
	start, left := map[int32]kgo.Offset{}, map[int32]int64{}
	for p, s := range parts {
		start[p], left[p] = kgo.NewOffset().At(s.from), s.end
	}
	// a transaction ends with a control record: without them, the end would never be seen
	cl, err := a.client(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: start}), kgo.KeepControlRecords())
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	var out []*kgo.Record
	for len(left) > 0 {
		poll, cancel := context.WithTimeout(ctx, readIdle)
		fetches := cl.PollFetches(poll)
		cancel()
		for _, f := range fetches.Errors() {
			if !errors.Is(f.Err, context.DeadlineExceeded) && !errors.Is(f.Err, context.Canceled) {
				return nil, fmt.Errorf("read %s: %w", topic, f.Err)
			}
		}
		if fetches.NumRecords() == 0 {
			return out, ctx.Err()
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			end, ok := left[rec.Partition]
			if !ok {
				return
			}
			if rec.Offset < end && !rec.Attrs.IsControl() {
				out = append(out, rec)
			}
			if rec.Offset+1 >= end {
				delete(left, rec.Partition)
			}
		})
	}
	return out, nil
}

func (a *Agent) handleRecords(w http.ResponseWriter, r *http.Request) {
	svc := r.URL.Query().Get("service")
	recs, err := a.proxyRecords(r.Context(), svc)
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	pods, err := a.pods(r.Context())
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	byIP := map[string]string{}
	for _, p := range pods {
		byIP[p.ip] = p.service
	}
	for i := range recs {
		recs[i].Caller = byIP[recs[i].RemoteIP]
	}
	writeJSON(w, http.StatusOK, recs)
}

func (a *Agent) handleClear(w http.ResponseWriter, r *http.Request) {
	var req agentapi.ClearRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	for _, svc := range req.Services {
		if err := a.clearProxy(r.Context(), svc); err != nil {
			fail(w, http.StatusBadGateway, err)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) proxyRecords(ctx context.Context, svc string) ([]agentapi.Record, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://%s:%d/records", svc, agentapi.AdminPort), nil)
	resp, err := a.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("proxy of %s: %w", svc, err)
	}
	defer resp.Body.Close()
	var recs []agentapi.Record
	if err := json.NewDecoder(resp.Body).Decode(&recs); err != nil {
		return nil, fmt.Errorf("proxy of %s: %w", svc, err)
	}
	return recs, nil
}

func (a *Agent) clearProxy(ctx context.Context, svc string) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, fmt.Sprintf("http://%s:%d/records", svc, agentapi.AdminPort), nil)
	resp, err := a.http.Do(req)
	if err != nil {
		return fmt.Errorf("proxy of %s: %w", svc, err)
	}
	resp.Body.Close()
	return nil
}

// pod is a pod of the flow that has an IP.
type pod struct {
	ip, name string
	service  string // label app.kubernetes.io/name
	stopping bool
}

// pods lists the pods of the flow using the in-cluster API.
func (a *Agent) pods(ctx context.Context) ([]pod, error) {
	const sa = "/var/run/secrets/kubernetes.io/serviceaccount/"
	token, err := os.ReadFile(sa + "token")
	if err != nil {
		return nil, fmt.Errorf("no service account token: %w", err)
	}
	ca, err := os.ReadFile(sa + "ca.crt")
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	cl := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		"https://kubernetes.default.svc/api/v1/namespaces/"+a.Namespace+"/pods", nil)
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	resp, err := cl.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("list pods: %s: %s", resp.Status, b)
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name              string            `json:"name"`
				Labels            map[string]string `json:"labels"`
				DeletionTimestamp string            `json:"deletionTimestamp"`
			} `json:"metadata"`
			Status struct {
				PodIP string `json:"podIP"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		return nil, err
	}
	var out []pod
	for _, p := range list.Items {
		if p.Status.PodIP != "" {
			out = append(out, pod{ip: p.Status.PodIP, name: p.Metadata.Name,
				service: p.Metadata.Labels["app.kubernetes.io/name"], stopping: p.Metadata.DeletionTimestamp != ""})
		}
	}
	return out, nil
}
