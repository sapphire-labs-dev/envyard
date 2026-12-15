// ledger turns approved payments into entries: it reads and writes Avro messages with a Schema Registry and
// keeps the entries in MySQL.
package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"log"
	"math/big"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/twmb/avro"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
)

//go:embed entry-recorded.avsc
var entrySchema string

type paymentApproved struct {
	PaymentID  string    `avro:"paymentId"`
	Amount     *big.Rat  `avro:"amount"`
	ApprovedAt time.Time `avro:"approvedAt"`
	Note       *string   `avro:"note"`
}

type entryRecorded struct {
	EntryID   string   `avro:"entryId"`
	PaymentID string   `avro:"paymentId"`
	Amount    *big.Rat `avro:"amount"`
	Kind      string   `avro:"kind"`
	Note      *string  `avro:"note"`
}

type entryAcknowledged struct {
	EntryID string `avro:"entryId"`
}

func must[T any](v T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return v
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	db := must(sql.Open("mysql", os.Getenv("DATABASE_DSN")))
	for i := 0; ; i++ {
		_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS entries (
			id VARCHAR(32) PRIMARY KEY, payment_id VARCHAR(64) NOT NULL, amount DECIMAL(12,2) NOT NULL,
			approved_at DATETIME NOT NULL, acknowledged BOOLEAN NOT NULL DEFAULT FALSE)`)
		if err == nil {
			break
		}
		if i == 30 {
			log.Fatal(err)
		}
		time.Sleep(time.Second)
	}

	registry := must(sr.NewClient(sr.URLs(os.Getenv("SCHEMA_REGISTRY_URL"))))
	entry := avro.MustParse(entrySchema)
	entryID := must(registry.CreateSchema(ctx, "entry-recorded-value", sr.Schema{Schema: entrySchema})).ID

	cl := must(kgo.NewClient(kgo.SeedBrokers(os.Getenv("KAFKA_BROKERS")), kgo.ConsumerGroup("ledger"),
		kgo.ConsumeTopics("payment-approved", "entry-acknowledged"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())))
	defer cl.Close() // leaves the group

	var header sr.ConfluentHeader
	read := func(value []byte, out any) error {
		id, body, err := header.DecodeID(value)
		if err != nil {
			return err
		}
		s, err := registry.SchemaByID(ctx, id)
		if err != nil {
			return err
		}
		_, err = must(avro.Parse(s.Schema)).Decode(body, out, avro.SkipUnknown())
		return err
	}

	record := func(value []byte) error {
		var p paymentApproved
		if err := read(value, &p); err != nil {
			return err
		}
		id := make([]byte, 8)
		_, _ = rand.Read(id)
		e := entryRecorded{EntryID: hex.EncodeToString(id), PaymentID: p.PaymentID, Amount: p.Amount, Kind: "CREDIT", Note: p.Note}
		if p.Amount.Sign() < 0 {
			e.Kind = "DEBIT"
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO entries (id, payment_id, amount, approved_at) VALUES (?, ?, ?, ?)",
			e.EntryID, e.PaymentID, e.Amount.FloatString(2), p.ApprovedAt.UTC()); err != nil {
			return err
		}
		body, err := entry.Encode(e)
		if err != nil {
			return err
		}
		b, _ := header.AppendEncode(nil, entryID, nil)
		return cl.ProduceSync(ctx, &kgo.Record{Topic: "entry-recorded", Value: append(b, body...)}).FirstErr()
	}

	acknowledge := func(value []byte) error {
		var a entryAcknowledged
		if err := read(value, &a); err != nil {
			return err
		}
		_, err := db.ExecContext(ctx, "UPDATE entries SET acknowledged = TRUE WHERE id = ?", a.EntryID)
		return err
	}

	for ctx.Err() == nil {
		cl.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			handle := record
			if r.Topic == "entry-acknowledged" {
				handle = acknowledge
			}
			if err := handle(r.Value); err != nil {
				log.Printf("%s: %v", r.Topic, err)
			}
		})
	}
}
