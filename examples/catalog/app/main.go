// Command catalog keeps the prices that another system publishes, and shows each product with the stock of the supplier.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

type config struct {
	Kafka, Redis, Database, Supplier string
	CacheMinutes                     int
}

type change struct {
	EventID string  `json:"eventId"`
	SKU     string  `json:"sku"`
	Price   float64 `json:"price"`
}

type product struct {
	SKU      string  `json:"sku"`
	Price    float64 `json:"price"`
	Currency string  `json:"currency"`
	Category string  `json:"category"`
	Stock    *int    `json:"stock"`
}

type catalog struct {
	config
	db    *pgxpool.Pool
	cache *redis.Client
	kafka *kgo.Client

	applied, duplicate, hits, misses atomic.Int64
}

// The categories come with the database, as with any migration.
const schema = `
CREATE TABLE IF NOT EXISTS categories (id int PRIMARY KEY, name text NOT NULL);
INSERT INTO categories VALUES (1, 'furniture') ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS products (sku text PRIMARY KEY, price numeric NOT NULL, category int NOT NULL REFERENCES categories);`

func main() {
	c := &catalog{}
	b, err := os.ReadFile("/etc/catalog/config.json")
	if err == nil {
		err = json.Unmarshal(b, &c.config)
	}
	if err != nil {
		log.Fatal("config: ", err)
	}
	ctx := context.Background()
	if c.db, err = pgxpool.New(ctx, c.Database); err != nil {
		log.Fatal(err)
	}
	if _, err := c.db.Exec(ctx, schema); err != nil {
		log.Fatal("schema: ", err)
	}
	c.cache = redis.NewClient(&redis.Options{Addr: c.Redis})
	c.kafka, err = kgo.NewClient(kgo.SeedBrokers(strings.Split(c.Kafka, ",")...), kgo.ConsumerGroup("catalog"),
		kgo.ConsumeTopics("price-changed"), kgo.DisableAutoCommit(), kgo.AllowAutoTopicCreation())
	if err != nil {
		log.Fatal(err)
	}
	go c.consume(ctx)

	metrics := http.NewServeMux()
	metrics.HandleFunc("GET /metrics", c.metrics)
	go func() { log.Fatal(http.ListenAndServe(":9090", metrics)) }()

	api := http.NewServeMux()
	api.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {})
	api.HandleFunc("GET /products/{sku}", c.get)
	go func() { log.Fatal(http.ListenAndServe(":8080", api)) }()
	log.Print("listening on :8080")

	stop, cancel := signal.NotifyContext(ctx, syscall.SIGTERM, os.Interrupt)
	defer cancel()
	<-stop.Done()
	c.kafka.Close() // leaves the group: the next instance does not have to wait for this one to be given up
}

func (c *catalog) consume(ctx context.Context) {
	for {
		fetches := c.kafka.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if err := c.apply(ctx, r.Value); err != nil {
				log.Printf("price-changed: %v", err)
			}
			if err := c.kafka.CommitRecords(ctx, r); err != nil {
				log.Printf("commit: %v", err)
			}
		})
	}
}

func (c *catalog) apply(ctx context.Context, message []byte) error {
	var ch change
	if err := json.Unmarshal(message, &ch); err != nil {
		return err
	}
	first, err := c.cache.SetNX(ctx, "event:"+ch.EventID, time.Now().Format(time.RFC3339), 30*24*time.Hour).Result()
	if err != nil {
		return err
	}
	if !first {
		c.duplicate.Add(1)
		log.Printf("event %s: already applied", ch.EventID)
		return nil
	}
	if _, err := c.db.Exec(ctx, `INSERT INTO products VALUES ($1, $2, 1) ON CONFLICT (sku) DO UPDATE SET price = $2`, ch.SKU, ch.Price); err != nil {
		return err
	}
	c.cache.Del(ctx, "product:"+ch.SKU)
	b, _ := json.Marshal(ch)
	if err := c.kafka.ProduceSync(ctx, &kgo.Record{Topic: "product-updated", Key: []byte(ch.SKU), Value: b}).FirstErr(); err != nil {
		return err
	}
	c.applied.Add(1)
	log.Printf("event %s: the price of %s is %v", ch.EventID, ch.SKU, ch.Price)
	return nil
}

func (c *catalog) get(w http.ResponseWriter, r *http.Request) {
	key := "product:" + r.PathValue("sku")
	if b, err := c.cache.Get(r.Context(), key).Bytes(); err == nil {
		c.hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
		return
	}
	c.misses.Add(1)
	p := product{SKU: r.PathValue("sku"), Currency: os.Getenv("CURRENCY")}
	err := c.db.QueryRow(r.Context(), `SELECT p.price::float8, c.name FROM products p JOIN categories c ON c.id = p.category WHERE sku = $1`, p.SKU).
		Scan(&p.Price, &p.Category)
	if errors.Is(err, pgx.ErrNoRows) {
		http.Error(w, "no such product", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	p.Stock = c.stock(r.Context(), p.SKU)
	b, _ := json.Marshal(p)
	if p.Stock != nil { // without the stock, the next one asks again
		c.cache.Set(r.Context(), key, b, time.Duration(c.CacheMinutes)*time.Minute)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

// stock is nil when the supplier does not answer in a second.
func (c *catalog) stock(ctx context.Context, sku string) *int {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Supplier+"/stock/"+sku, nil)
	if err != nil {
		return nil
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("supplier: %v", err)
		return nil
	}
	defer resp.Body.Close()
	var body struct{ Available int }
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&body) != nil {
		log.Printf("supplier: %s", resp.Status)
		return nil
	}
	return &body.Available
}

func (c *catalog) metrics(w http.ResponseWriter, _ *http.Request) {
	fmt.Fprintf(w, "# TYPE catalog_price_changes_total counter\ncatalog_price_changes_total{result=\"applied\"} %d\ncatalog_price_changes_total{result=\"duplicate\"} %d\n"+
		"# TYPE catalog_cache_total counter\ncatalog_cache_total{result=\"hit\"} %d\ncatalog_cache_total{result=\"miss\"} %d\n",
		c.applied.Load(), c.duplicate.Load(), c.hits.Load(), c.misses.Load())
}
