package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

func describe(msgs []agentapi.Message) string {
	var out []string
	for _, m := range msgs {
		out = append(out, fmt.Sprintf("%s %v %s", m.Topic, m.Headers, m.Value))
	}
	return strings.Join(out, "|")
}

func TestMessagesSentToSQS(t *testing.T) {
	target := func(action string) map[string]string { return map[string]string{"X-Amz-Target": "AmazonSQS." + action} }
	form := url.Values{"Action": {"SendMessage"}, "MessageBody": {`{"a": 1}`}, "MessageAttribute.1.Name": {"trace"},
		"MessageAttribute.1.Value.DataType": {"String"}, "MessageAttribute.1.Value.StringValue": {"x"}}
	batch := url.Values{"Action": {"SendMessageBatch"}, "QueueUrl": {"http://sqs:9324/000000000000/q"},
		"SendMessageBatchRequestEntry.1.Id": {"a"}, "SendMessageBatchRequestEntry.1.MessageBody": {"1"},
		"SendMessageBatchRequestEntry.2.Id": {"b"}, "SendMessageBatchRequestEntry.2.MessageBody": {"2"}}
	for name, c := range map[string]struct {
		rec  agentapi.Record
		want string
	}{
		"json": {agentapi.Record{Status: 200, RequestHeaders: target("SendMessage"), RequestBody: `{"QueueUrl": "http://sqs:9324/000000000000/q.fifo",
			"MessageBody": "{}", "MessageGroupId": "g", "MessageAttributes": {"b": {"DataType": "Binary", "BinaryValue": "/w=="},
			"n": {"DataType": "Number", "StringValue": "5"}}}`}, `q.fifo map[MessageGroupId:g b:base64:/w== n:5] {}`},
		"json batch, one refused": {agentapi.Record{Status: 200, RequestHeaders: target("SendMessageBatch"), RequestBody: `{"QueueUrl": "q",
			"Entries": [{"Id": "a", "MessageBody": "1"}, {"Id": "b", "MessageBody": "2"}]}`, ResponseBody: `{"Failed": [{"Id": "a"}]}`}, `q map[] 2`},
		"form, at the URL of the queue": {agentapi.Record{Status: 200, Path: "/000000000000/q", RequestBody: form.Encode()}, `q map[trace:x] {"a": 1}`},
		"form batch, one refused": {agentapi.Record{Status: 200, Path: "/", RequestBody: batch.Encode(),
			ResponseBody: "<r><BatchResultErrorEntry><Code>x</Code><Id>b</Id></BatchResultErrorEntry></r>"}, `q map[] 1`},
		"refused": {agentapi.Record{Status: 400, RequestHeaders: target("SendMessage"), RequestBody: `{"QueueUrl": "q", "MessageBody": "1"}`}, ""},
	} {
		if got := describe(sqsSent(c.rec)); got != c.want {
			t.Errorf("%s: %s", name, got)
		}
	}
	if m := sqsSent(agentapi.Record{Status: 200, RequestHeaders: target("SendMessage"), RequestBody: `{"cut`}); len(m) != 1 || m[0].Error == "" {
		t.Errorf("a broken request is hidden: %+v", m)
	}
}

// A service that asks for messages in a loop must not push what was sent out of the recording.
func TestProxyKeepsOnlySends(t *testing.T) {
	back := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(w, r.Body) }))
	defer back.Close()
	p, err := NewProxy(back.URL)
	if err != nil {
		t.Fatal(err)
	}
	p.Keep = KeepSQSSends
	front := httptest.NewServer(p.Handler())
	defer front.Close()
	for _, action := range []string{"ReceiveMessage", "SendMessage", "DeleteMessage", "SendMessageBatch"} {
		req, _ := http.NewRequest(http.MethodPost, front.URL, strings.NewReader(action))
		req.Header.Set("X-Amz-Target", "AmazonSQS."+action)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if string(b) != action {
			t.Errorf("%s: answered %q", action, b)
		}
	}
	if len(p.records) != 2 || p.records[0].RequestBody != "SendMessage" || p.records[1].RequestBody != "SendMessageBatch" {
		t.Errorf("records: %+v", p.records)
	}
}

func TestParseDefinitions(t *testing.T) {
	d, err := agentapi.ParseDefinitions([]byte(`{"rabbit_version": "4", "users": [{"name": "x"}], "queues": [{"name": "q", "vhost": "/",
		"arguments": {"x-message-ttl": 5000, "x-list": [1.5]}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	args := amqpTable(d.Queues[0].Arguments)
	if args["x-message-ttl"] != int64(5000) || fmt.Sprint(args["x-list"]) != "[1.5]" || args.Validate() != nil {
		t.Errorf("arguments: %#v", args)
	}
	if _, err := agentapi.ParseDefinitions([]byte(`{"queues": [{"name": "q", "vhost": "other"}]}`)); err == nil {
		t.Error("another virtual host was accepted")
	}
}

// TestRabbitMQ needs a server: RABBITMQ_TEST_URL=amqp://user:password@localhost:5672, with its tracing on.
func TestRabbitMQ(t *testing.T) {
	addr := os.Getenv("RABBITMQ_TEST_URL")
	if addr == "" {
		t.Skip("RABBITMQ_TEST_URL is not set")
	}
	a := NewAgent("ns", nil)
	a.Rabbit = addr
	call := func(path string, req any) (int, string) {
		t.Helper()
		b, _ := json.Marshal(req)
		w := httptest.NewRecorder()
		a.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b)))
		return w.Code, w.Body.String()
	}
	ok := func(path string, req any) string {
		t.Helper()
		code, body := call(path, req)
		if code >= 300 {
			t.Fatalf("%s: %d %s", path, code, body)
		}
		return body
	}
	suffix := fmt.Sprint(time.Now().UnixNano())
	exchange, queue, dead := "ex.a-"+suffix, "q-"+suffix, "dead-"+suffix
	ok("/rabbitmq/definitions", map[string]any{
		"exchanges": []any{map[string]any{"name": exchange, "type": "topic", "durable": true}, map[string]any{"name": "amq.direct", "type": "direct"}},
		"queues": []any{map[string]any{"name": queue, "durable": true, "arguments": map[string]any{"x-dead-letter-exchange": "",
			"x-dead-letter-routing-key": dead, "x-message-ttl": 60000}}, map[string]any{"name": dead, "durable": true, "type": "quorum"}},
		"bindings": []any{map[string]any{"source": exchange, "destination": queue, "destination_type": "queue", "routing_key": "order.#"}},
	})
	conn, err := amqp.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, _ := conn.Channel()
	defer func() {
		_, _ = ch.QueueDelete(queue, false, false, false)
		_, _ = ch.QueueDelete(dead, false, false, false)
		_ = ch.ExchangeDelete(exchange, false, false)
	}()

	read := agentapi.Consumer{Service: "svc", Topic: queue}
	if body := ok("/rabbitmq/consumers", agentapi.ConsumersRequest{Consumers: []agentapi.Consumer{read, {Service: "svc", Topic: "none-" + suffix}}}); !strings.Contains(body, "svc is not reading queue q-") || !strings.Contains(body, "does not exist") {
		t.Errorf("pending: %s", body)
	}

	// from before the mark
	_ = ch.PublishWithContext(context.Background(), exchange, "order.old", false, false, amqp.Publishing{Body: []byte("old")})
	ok("/reset", agentapi.ResetRequest{RabbitMQ: []string{queue, "none-" + suffix}})
	if q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil); err != nil || q.Messages != 0 {
		t.Errorf("the reset left %d message(s), %v", q.Messages, err)
	}
	ok("/brokers/rabbitmq/mark", nil)

	ok("/brokers/rabbitmq/send", agentapi.ProduceAction{Topic: exchange + "/order.created", Value: json.RawMessage(`{"id":1}`),
		Headers: map[string]string{"correlation-id": "c-1", "tenant": "acme", "bin": "base64:/w=="}})
	ok("/brokers/rabbitmq/send", agentapi.ProduceAction{Topic: queue, Value: json.RawMessage(`{"id":2}`)})
	if err := ch.PublishWithContext(context.Background(), exchange, "nobody.listens", false, false,
		amqp.Publishing{Body: []byte{0xff}, Headers: amqp.Table{"n": int32(7), "t": amqp.Table{"a": "b"}}, Type: "X"}); err != nil {
		t.Fatal(err)
	}
	for topic, want := range map[string]string{
		exchange + "/other": "no queue is bound to exchange '" + exchange + "' for routing key 'other'",
		"none-" + suffix:    "queue 'none-" + suffix + "' does not exist",
		"nope/x":            "exchange 'nope' does not exist",
	} {
		if code, body := call("/brokers/rabbitmq/send", agentapi.ProduceAction{Topic: topic, Value: json.RawMessage(`{}`)}); code < 300 || !strings.Contains(body, want) {
			t.Errorf("%s: %d %s", topic, code, body)
		}
	}

	time.Sleep(50 * time.Millisecond) // the last publishing above has no confirmation
	w := httptest.NewRecorder()
	a.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/brokers/rabbitmq/messages", nil))
	var msgs []agentapi.Message
	if err := json.Unmarshal(w.Body.Bytes(), &msgs); err != nil || w.Code != http.StatusOK {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	got := strings.ReplaceAll(describe(msgs), suffix, "0")
	for _, want := range []string{`ex.a-0/order.created map[bin:base64:/w== content-type:application/json correlation-id:c-1 delivery-mode:2 tenant:acme] {"id":1}`,
		`q-0 map[content-type:application/json delivery-mode:2] {"id":2}`, `ex.a-0/nobody.listens map[n:7 t:{"a":"b"} type:X] base64:/w==`} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %s in\n%s", want, got)
		}
	}
	if strings.Contains(got, "order.old") || strings.Contains(got, syncKey) {
		t.Errorf("too much: %s", got)
	}
	if q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil); err != nil || q.Messages != 2 {
		t.Errorf("looking took messages away: %d left, %v", q.Messages, err)
	}

	// a lost connection is told, and the next scenario starts again
	a.rabbit.mu.Lock()
	lost := a.rabbit.conn
	a.rabbit.mu.Unlock()
	_ = lost.Close()
	time.Sleep(100 * time.Millisecond)
	if _, err := a.rabbitMessages(context.Background()); err == nil || !strings.Contains(err.Error(), "lost") {
		t.Errorf("after a lost connection: %v", err)
	}
	ok("/brokers/rabbitmq/mark", nil)
	if _, err := a.rabbitMessages(context.Background()); err != nil {
		t.Error(err)
	}
}

// A reader that went away while it waited must not get the next message.
func TestSQSLongPoll(t *testing.T) {
	var mu sync.Mutex
	queue, polls := []string{}, 0
	back := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "WaitTimeSeconds=5") || strings.Contains(string(b), `"WaitTimeSeconds":5`) {
			t.Errorf("the server was asked to wait: %s", b)
		}
		mu.Lock()
		defer mu.Unlock()
		polls++
		if len(queue) == 0 {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		_, _ = fmt.Fprintf(w, `{"Messages": [{"ReceiptHandle": "h", "Body": %q}]}`, queue[0])
		queue = queue[1:]
	}))
	defer back.Close()
	p, err := NewProxy(back.URL)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(p.SQSHandler())
	defer front.Close()
	receive := func(ctx context.Context, body, target string) (string, error) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, front.URL, strings.NewReader(body))
		if target != "" {
			req.Header.Set("X-Amz-Target", target)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return string(b), err
	}
	const target = "AmazonSQS.ReceiveMessage"
	gone, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if _, err := receive(gone, `{"WaitTimeSeconds": 5}`, target); err == nil {
		t.Fatal("it did not wait")
	}
	time.Sleep(2 * sqsPollEvery)
	for _, c := range []struct{ body, target string }{{`{"WaitTimeSeconds": 5}`, target}, {"Action=ReceiveMessage&WaitTimeSeconds=5", ""}} {
		time.AfterFunc(150*time.Millisecond, func() { mu.Lock(); queue = append(queue, "m"); mu.Unlock() })
		if got, err := receive(context.Background(), c.body, c.target); err != nil || !strings.Contains(got, `"Body": "m"`) {
			t.Errorf("%s: %s, %v", c.body, got, err)
		}
	}
	start := time.Now()
	if got, err := receive(context.Background(), `{"WaitTimeSeconds": 1}`, target); err != nil || got != "{}" || time.Since(start) < time.Second {
		t.Errorf("without messages: %s, %v after %s", got, err, time.Since(start))
	}
}
