// The three services of the example, in one binary (ROLE says which one runs):
//
//	orders-api  POST /orders -> publishes order-requested, blocks until order-result answers
//	stock       order-requested -> stock-reserved
//	billing     stock-reserved  -> order-result
//
// It is a request-reply over Kafka: the HTTP request of orders-api only ends when a message with its
// correlationId comes back, after two other services handled it.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type message struct {
	CorrelationID string `json:"correlationId"`
	SKU           string `json:"sku"`
	Quantity      int    `json:"quantity"`
	Status        string `json:"status,omitempty"`
}

func main() {
	switch role := os.Getenv("ROLE"); role {
	case "orders-api":
		ordersAPI()
	case "stock":
		worker("stock", "order-requested", "stock-reserved", func(m *message) {
			m.Status = "RESERVED"
			if m.Quantity > 100 {
				m.Status = "OUT_OF_STOCK"
			}
		})
	case "billing":
		worker("billing", "stock-reserved", "order-result", func(m *message) {
			if m.Status == "RESERVED" {
				m.Status = "CONFIRMED"
			} else {
				m.Status = "REJECTED"
			}
		})
	default:
		log.Fatalf("unknown ROLE %q", role)
	}
}

func client(group, topic string, offset kgo.Offset) *kgo.Client {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(os.Getenv("KAFKA_BROKERS")),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(offset),
		kgo.AllowAutoTopicCreation(),
		kgo.MetadataMinAge(250*time.Millisecond),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, p map[string][]int32) {
			log.Printf("%s: assigned %v", group, p)
		}),
	)
	if err != nil {
		log.Fatal(err)
	}
	// Leave the group when the pod stops: otherwise Kafka keeps its partitions for a dead member until the
	// session times out, and the next pod reads nothing meanwhile.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, os.Interrupt)
	go func() {
		<-stop
		cl.Close()
		os.Exit(0)
	}()
	return cl
}

// publish sends a message; its headers go along the whole chain.
func publish(ctx context.Context, cl *kgo.Client, topic string, m message, headers []kgo.RecordHeader) error {
	b, _ := json.Marshal(m)
	return cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(m.CorrelationID), Headers: headers, Value: b}).FirstErr()
}

// consume calls handle for every valid message, forever.
func consume(cl *kgo.Client, handle func(message, []kgo.RecordHeader)) {
	for {
		fetches := cl.PollFetches(context.Background())
		fetches.EachError(func(t string, _ int32, err error) { log.Printf("fetch %s: %v", t, err) })
		fetches.EachRecord(func(r *kgo.Record) {
			var m message
			if err := json.Unmarshal(r.Value, &m); err != nil {
				log.Printf("%s: skipping invalid message: %v", r.Topic, err)
				return
			}
			handle(m, r.Headers)
		})
	}
}

// worker reads a topic and publishes the result to the next one. It has no HTTP port.
func worker(group, from, to string, handle func(*message)) {
	cl := client(group, from, kgo.NewOffset().AtStart())
	consume(cl, func(m message, headers []kgo.RecordHeader) {
		handle(&m)
		if err := publish(context.Background(), cl, to, m, headers); err != nil {
			log.Printf("publish %s: %v", to, err)
		}
	})
}

func ordersAPI() {
	timeout, err := time.ParseDuration(os.Getenv("REPLY_TIMEOUT"))
	if err != nil {
		log.Fatalf("REPLY_TIMEOUT: %v", err)
	}
	// Like most request-reply code, it only cares about replies that arrive from now on.
	cl := client("orders-api", "order-result", kgo.NewOffset().AtEnd())

	var mu sync.Mutex
	waiting := map[string]chan message{}
	go consume(cl, func(m message, _ []kgo.RecordHeader) {
		mu.Lock()
		defer mu.Unlock()
		if ch, ok := waiting[m.CorrelationID]; ok {
			ch <- m
			delete(waiting, m.CorrelationID)
		}
	})

	http.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	http.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		var m message
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		id := make([]byte, 8)
		_, _ = rand.Read(id)
		m.CorrelationID = hex.EncodeToString(id)

		reply := make(chan message, 1)
		mu.Lock()
		waiting[m.CorrelationID] = reply
		mu.Unlock()
		defer func() { mu.Lock(); delete(waiting, m.CorrelationID); mu.Unlock() }()

		w.Header().Set("Content-Type", "application/json")
		tenant := []kgo.RecordHeader{{Key: "tenant", Value: []byte(r.Header.Get("X-Tenant"))}}
		if err := publish(r.Context(), cl, "order-requested", m, tenant); err != nil {
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		select {
		case res := <-reply:
			_ = json.NewEncoder(w).Encode(res)
		case <-time.After(timeout):
			w.WriteHeader(http.StatusGatewayTimeout)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "no reply in " + timeout.String()})
		case <-r.Context().Done():
		}
	})
	log.Print("orders-api on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
