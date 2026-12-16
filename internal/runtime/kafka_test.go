package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// TestTransactions needs a broker: KAFKA_TEST_BROKER=localhost:9092, which creates topics by itself.
func TestTransactions(t *testing.T) {
	broker := os.Getenv("KAFKA_TEST_BROKER")
	if broker == "" {
		t.Skip("KAFKA_TEST_BROKER is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	id := strconv.FormatInt(time.Now().UnixNano(), 36)
	client := func(opts ...kgo.Opt) *kgo.Client {
		t.Helper()
		cl, err := kgo.NewClient(append(opts, kgo.SeedBrokers(broker), kgo.AllowAutoTopicCreation(), kgo.UnknownTopicRetries(20))...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cl.Close)
		return cl
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	tx := client(kgo.TransactionalID(id))
	begin := func(topic, value string) {
		t.Helper()
		must(tx.BeginTransaction())
		must(tx.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(value)}).FirstErr())
	}
	a := NewAgent("ns", []string{broker})
	values := func(topic string) (out []string) {
		t.Helper()
		start := time.Now()
		w := httptest.NewRecorder()
		a.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/kafka/messages?topic="+topic, nil))
		var msgs []agentapi.Message
		if err := json.Unmarshal(w.Body.Bytes(), &msgs); err != nil {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
		if d := time.Since(start); d >= readIdle {
			t.Errorf("%s: it took %s", topic, d)
		}
		for _, m := range msgs {
			out = append(out, string(m.Value))
		}
		return out
	}

	committed, aborted, open := "committed-"+id, "aborted-"+id, "open-"+id
	begin(committed, `{"n":1}`)
	must(tx.EndTransaction(ctx, kgo.TryCommit))
	begin(aborted, `{"n":2}`)
	must(tx.EndTransaction(ctx, kgo.TryAbort))
	if got := values(committed); len(got) != 1 || got[0] != `{"n":1}` {
		t.Errorf("committed: %v", got)
	}
	if got := values(aborted); len(got) != 0 {
		t.Errorf("rolled back: %v", got)
	}

	// a group that read it all still has the lag of the record that ends the transaction
	g := client(kgo.ConsumerGroup("g-"+id), kgo.ConsumeTopics(committed), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit())
	read := g.PollFetches(ctx)
	must(read.Err())
	must(g.CommitRecords(ctx, read.Records()...))
	wait, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	if err := a.waitNoLag(wait, &agentapi.ResetResult{}); err != nil {
		t.Errorf("the reset waits for what nobody can read: %v", err)
	}

	begin(open, `{"n":3}`)
	if got := values(open); len(got) != 0 {
		t.Errorf("still open: %v", got)
	}
	must(tx.EndTransaction(ctx, kgo.TryAbort))
}

func TestResetStartsWithTheMessages(t *testing.T) {
	a := NewAgent("ns", []string{"kafka:9092"})
	req := agentapi.ResetRequest{Databases: []string{"postgres://x"}, Redis: "redis:6379", Kafka: true, SQS: true}
	var got []string
	for _, s := range append(a.resetMessages(req, &agentapi.ResetResult{}), a.resetData(req)...) {
		got = append(got, s.name)
	}
	want := []string{"sqs", "kafka", "sqs", "postgres", "redis"}
	if len(got) != len(want) {
		t.Fatalf("steps = %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("steps = %v", got)
		}
	}
}
