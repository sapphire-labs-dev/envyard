package runtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

// mockSet holds the Kafka mocks of the current scenario and remembers what they published.
type mockSet struct {
	changing sync.Mutex // one replacement at a time
	stop     func()     // stops the current mocks and waits for them

	mu        sync.Mutex // held while a reply is published, so that nobody sees it before it is in published
	published map[string]bool
}

func recordID(topic string, partition int32, offset int64) string {
	return fmt.Sprintf("%s/%d/%d", topic, partition, offset)
}

// tag marks the messages that mocks published.
func (m *mockSet) tag(msgs []Message) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, msg := range msgs {
		msgs[i].Mocked = m.published[recordID(msg.Topic, msg.Partition, msg.Offset)]
	}
}

// handleKafkaMocks replaces the mocks. They answer every message published after it returns.
func (a *Agent) handleKafkaMocks(w http.ResponseWriter, r *http.Request) {
	var req KafkaMocksRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	a.mocks.changing.Lock()
	defer a.mocks.changing.Unlock()
	if a.mocks.stop != nil {
		a.mocks.stop()
		a.mocks.stop = nil
	}
	if len(req.Mocks) == 0 {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	var topics []string
	for _, m := range req.Mocks {
		topics = append(topics, m.Topic)
	}
	for _, m := range req.Mocks { // fails now, not when a message arrives
		if m.ReplySchema == nil {
			continue
		}
		if m.ReplySchema.Raw {
			continue
		}
		if _, _, err := a.register(ctx, m.ReplyTopic, m.ReplySchema); err != nil {
			fail(w, http.StatusBadRequest, fmt.Errorf("messages for %s: %w", m.ReplyTopic, err))
			return
		}
	}
	ends, err := a.endOffsets(ctx, topics)
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	// Explicit offsets and no group: nothing published from now on is missed, and a reset does not wait for it.
	from := map[string]map[int32]kgo.Offset{}
	for _, t := range topics {
		if len(ends[t]) == 0 {
			fail(w, http.StatusBadRequest, fmt.Errorf("topic %s does not exist (run without --skip-deploy)", t))
			return
		}
		from[t] = map[int32]kgo.Offset{}
		for p, end := range ends[t] {
			from[t][p] = kgo.NewOffset().At(end)
		}
	}
	cl, err := a.client(kgo.ConsumePartitions(from))
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	run, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cl.Close()
		for run.Err() == nil {
			cl.PollFetches(run).EachRecord(func(rec *kgo.Record) { a.answer(run, cl, req.Mocks, rec) })
		}
	}()
	a.mocks.stop = func() { stop(); <-done }
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) answer(ctx context.Context, cl *kgo.Client, mocks []KafkaMock, rec *kgo.Record) {
	value, err := a.decode(ctx, rec.Topic, rec.Value)
	if err != nil {
		log.Printf("mock: message on %s: %v", rec.Topic, err) // a mock without 'with' still answers it
	}
	m := &a.mocks
	encode := func(m KafkaMock, body []byte) ([]byte, error) {
		return a.encode(ctx, m.ReplyTopic, m.ReplySchema, body)
	}
	for _, reply := range repliesTo(mocks, rec, value, encode) {
		m.mu.Lock()
		out, err := cl.ProduceSync(ctx, reply).First()
		if err != nil {
			log.Printf("mock: publish to %s: %v", reply.Topic, err)
		} else {
			if m.published == nil {
				m.published = map[string]bool{}
			}
			m.published[recordID(out.Topic, out.Partition, out.Offset)] = true
		}
		m.mu.Unlock()
	}
}

// repliesTo returns what the mocks publish for a message: one reply per topic, from the last mock that matches
// (like the HTTP ones). A reply keeps the key of the message. Value is the JSON of the message.
func repliesTo(mocks []KafkaMock, rec *kgo.Record, value string, encode func(KafkaMock, []byte) ([]byte, error)) []*kgo.Record {
	var out []*kgo.Record
	var topics []string
	for _, m := range slices.Backward(mocks) {
		if m.Topic != rec.Topic || slices.Contains(topics, m.ReplyTopic) {
			continue
		}
		var match any
		if len(m.Match) > 0 {
			match, _ = jsonmatch.Decode(string(m.Match))
		}
		diffs, vars := jsonmatch.MatchMessage(m.Headers, len(m.Match) > 0, match, headersText(rec.Headers),
			value, "the message", false, nil)
		if len(diffs) > 0 {
			continue
		}
		body, err := jsonmatch.Decode(string(m.Reply))
		if err != nil {
			log.Printf("mock: invalid reply: %v", err)
			continue
		}
		filled, err := json.Marshal(jsonmatch.Fill(body, vars))
		if err == nil {
			filled, err = encode(m, filled)
		}
		if err != nil {
			log.Printf("mock: invalid reply: %v", err)
			continue
		}
		headers := map[string]string{}
		for k, v := range m.ReplyHeaders {
			headers[k] = jsonmatch.Text(jsonmatch.Fill(v, vars))
		}
		topics = append(topics, m.ReplyTopic)
		out = append(out, &kgo.Record{Topic: m.ReplyTopic, Key: rec.Key, Headers: recordHeaders(headers), Value: filled})
	}
	return out
}

// binaryPrefix marks a Kafka header that is not text, such as the correlation id of Spring's ReplyingKafkaTemplate.
const binaryPrefix = "base64:"

// headerText is a Kafka header value as scenarios see it.
func headerText(v []byte) string {
	if utf8.Valid(v) && !strings.HasPrefix(string(v), binaryPrefix) {
		return string(v)
	}
	return binaryPrefix + base64.StdEncoding.EncodeToString(v)
}

// headerBytes is the opposite of headerText.
func headerBytes(s string) []byte {
	if enc, ok := strings.CutPrefix(s, binaryPrefix); ok {
		if b, err := base64.StdEncoding.DecodeString(enc); err == nil {
			return b
		}
	}
	return []byte(s)
}

func headersText(hs []kgo.RecordHeader) map[string]string {
	out := make(map[string]string, len(hs))
	for _, h := range hs {
		out[h.Key] = headerText(h.Value) // repeated: the last one wins, as in Kafka's lastHeader
	}
	return out
}

func recordHeaders(hs map[string]string) []kgo.RecordHeader {
	out := make([]kgo.RecordHeader, 0, len(hs))
	for k, v := range hs {
		out = append(out, kgo.RecordHeader{Key: k, Value: headerBytes(v)})
	}
	slices.SortFunc(out, func(a, b kgo.RecordHeader) int { return strings.Compare(a.Key, b.Key) })
	return out
}
