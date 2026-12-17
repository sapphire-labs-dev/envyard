package runner

import (
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// StepResult is one line of a scenario and how it went.
type StepResult struct {
	Line int
	Text string
	Role string // "mock", "fault", "given", "wait", "restart", "when", "then"
	OK   bool
	Msg  string
	// Skipped: something before it failed, so it was not reached.
	Skipped bool
	// Seen is what the line got: the answer, or the message, rows or value that it matched.
	Seen string
	At   time.Time // when it started: for a Then, when its trigger did
	Took time.Duration
}

// Verdict says how an event relates to the scenario.
type Verdict string

// Verdicts, as the report colors them.
const (
	Trigger    Verdict = "trigger"    // the When
	Verified   Verdict = "verified"   // a Then describes it
	Forbidden  Verdict = "forbidden"  // a Then not describes it
	Unverified Verdict = "unverified" // it happened, but no line checks it
)

// Event is something that happened after the trigger: an HTTP call seen by a proxy, a message or an S3 object.
type Event struct {
	Time     time.Time
	Kind     string // "http", "s3" or the broker of a message: "kafka", "rabbitmq", "sqs"
	From, To string // services; To is "(topic)" for messages and "(bucket)" for objects; From is "envyard" for the trigger
	Method   string
	Path     string // for objects, the key
	Status   int
	Headers  map[string]string // of the request or message
	Request  string
	Response string
	Topic    string
	// Partition, Offset and Key are where a Kafka message is.
	Partition int32
	Offset    int64
	Key       string
	Stubbed   bool // answered (or, for a message, published) by a Mock line
	Error     string
	Verdict   Verdict
	Lines     []int // .flowyard lines that describe it
}

// Envyard is how the agent appears as a caller.
const Envyard = "envyard"

// trace collects every recorded call and message after the trigger and relates them to the scenario's lines.
// It is best effort: a report must not fail a scenario.
func (r *Runner) trace(s *flowyard.Stage, seen watched, vars jsonmatch.Vars) []Event {
	evs := slices.Concat(r.httpEvents(), r.kafkaEvents(s, seen, vars), r.brokerEvents(), r.objectEvents(s, seen))
	if s.When != nil && s.When.Kind == flowyard.MessageInput && s.When.Broker == model.Kafka {
		// the trigger itself is a message published by Envyard: it is the first one on its topic
		for i := range evs {
			if evs[i].Kind == "kafka" && evs[i].Topic == s.When.Topic && !evs[i].Stubbed {
				evs[i].From = Envyard
				break
			}
		}
	}
	for i := range evs {
		judge(&evs[i], s, vars)
	}
	sort.SliceStable(evs, func(i, j int) bool { return evs[i].Time.Before(evs[j].Time) })
	return evs
}

func (r *Runner) httpEvents() []Event {
	var evs []Event
	for _, svc := range r.Recorded {
		recs, err := r.records(svc)
		if err != nil {
			continue
		}
		for _, rec := range recs {
			from := rec.Caller
			switch {
			case from == agentapi.AgentName:
				from = Envyard
			case from == "":
				from = "unknown " + rec.RemoteIP
			}
			evs = append(evs, Event{Time: rec.Time, Kind: "http", From: from, To: svc, Method: rec.Method,
				Path: rec.Path, Status: rec.Status, Headers: rec.RequestHeaders, Request: rec.RequestBody, Response: rec.ResponseBody,
				Stubbed: rec.Stubbed, Error: rec.Error})
		}
	}
	return evs
}

func (r *Runner) kafkaEvents(s *flowyard.Stage, seen watched, vars jsonmatch.Vars) []Event {
	var evs []Event
	for _, t := range slices.Concat(seen.topics, seen.others) {
		msgs, err := r.Agent.Messages(t)
		if err != nil {
			continue
		}
		for _, m := range msgs {
			from := r.publisher(s, t, m, vars)
			if m.Mocked {
				from = Envyard
			}
			evs = append(evs, Event{Time: m.Time, Kind: "kafka", From: from, To: "(" + t + ")",
				Topic: t, Partition: m.Partition, Offset: m.Offset, Key: m.Key,
				Headers: m.Headers, Request: m.Value, Error: m.Error, Stubbed: m.Mocked})
		}
	}
	return evs
}

// brokerEvents are the messages of RabbitMQ and SQS.
func (r *Runner) brokerEvents() []Event {
	var evs []Event
	for _, b := range r.Brokers {
		msgs, err := r.Agent.Sent(b)
		if err != nil {
			continue
		}
		for _, m := range msgs {
			from := m.From
			switch from {
			case agentapi.AgentName:
				from = Envyard
			case "":
				from = "?"
			}
			evs = append(evs, Event{Time: m.Time, Kind: b, From: from, To: "(" + m.Topic + ")",
				Topic: m.Topic, Headers: m.Headers, Request: m.Value, Error: m.Error})
		}
	}
	return evs
}

func (r *Runner) objectEvents(s *flowyard.Stage, seen watched) []Event {
	var evs []Event
	for _, b := range seen.buckets {
		objects, err := r.Agent.Objects(b, "*")
		if err != nil {
			continue
		}
		for _, o := range objects {
			from := r.writer(s, b, o.Key)
			if o.Mine {
				from = Envyard
			}
			evs = append(evs, Event{Time: o.Time, Kind: "s3", From: from, To: "(" + b + ")", Path: o.Key,
				Headers: o.Headers, Request: o.Body, Error: o.Error})
		}
	}
	return evs
}

// judge says what the lines of the stage make of an event: the trigger, verified, forbidden or none of them.
func judge(e *Event, s *flowyard.Stage, vars jsonmatch.Vars) {
	e.Verdict = Unverified
	if s.When != nil && isTrigger(s.When.Fill(vars), *e) {
		e.Verdict, e.Lines = Trigger, []int{s.When.Line}
		return
	}
	for _, st := range s.Thens {
		if describes(st.Fill(vars), *e, vars) {
			e.Lines = append(e.Lines, st.Line)
			if st.Negated {
				e.Verdict = Forbidden
			} else if e.Verdict != Forbidden {
				e.Verdict = Verified
			}
		}
	}
}

// publisher returns who sent a Kafka message, which Kafka does not tell: the service of the Then that describes it, else
// those of the flow that may have done it.
func (r *Runner) publisher(s *flowyard.Stage, topic string, m agentapi.Message, vars jsonmatch.Vars) string {
	var may, did []string
	add := func(to *[]string, name string) {
		if !slices.Contains(*to, name) {
			*to = append(*to, name)
		}
	}
	for _, name := range r.LW.Names() {
		if len(r.LW.Services[name].Manifest.Publishes(model.Address{Broker: model.Kafka, Name: topic})) > 0 &&
			(slices.Contains(r.Recorded, name) || slices.Contains(r.Workers, name)) {
			add(&may, name)
		}
	}
	for _, st := range s.Thens {
		if st.Kind != flowyard.MessageOutput || st.Broker != model.Kafka || !model.Matches(st.Topic, topic) {
			continue
		}
		add(&may, st.Service)
		if d, _ := diff(st.Fill(vars), m.Headers, m.Value, "", vars); d == "" {
			add(&did, st.Service)
		}
	}
	switch {
	case len(did) > 0:
		return strings.Join(did, " or ")
	case len(may) > 0:
		return strings.Join(may, " or ")
	}
	return "?"
}

// writer returns who wrote an object, which S3 does not tell: the service a Then names, else the only one of the
// flow that declares the bucket.
func (r *Runner) writer(s *flowyard.Stage, bucket, key string) string {
	for _, st := range s.Thens {
		if st.Kind == flowyard.S3Output && st.Bucket == bucket && model.Matches(st.Key, key) {
			return st.Service
		}
	}
	var real []string
	for _, name := range r.LW.BucketOwners(bucket) {
		if slices.Contains(r.Recorded, name) || slices.Contains(r.Workers, name) {
			real = append(real, name)
		}
	}
	if len(real) == 1 {
		return real[0]
	}
	return "?"
}

func isTrigger(w flowyard.Step, e Event) bool {
	switch w.Kind {
	case flowyard.HTTPRequest:
		return e.Kind == "http" && e.From == Envyard && e.To == w.Target && e.Method == w.Method && samePath(w.Path, e.Path)
	case flowyard.MessageInput:
		return e.Kind == w.Broker && e.From == Envyard && e.Topic == w.Topic && !e.Stubbed
	case flowyard.S3Input:
		return e.Kind == "s3" && e.From == Envyard && e.To == "("+w.Bucket+")" && e.Path == w.Key
	}
	return false
}

// describes says whether a Then (read as positive) matches the event.
func describes(st flowyard.Step, e Event, vars jsonmatch.Vars) bool {
	matches := func() bool {
		d, _ := diff(st, e.Headers, e.Request, "", vars)
		return d == ""
	}
	switch st.Kind {
	case flowyard.HTTPRequest:
		return e.Kind == "http" && e.From == st.Service && e.To == st.Target && e.Method == st.Method &&
			samePath(st.Path, e.Path) && matches()
	case flowyard.MessageOutput:
		return e.Kind == st.Broker && model.Matches(st.Topic, e.Topic) && !e.Stubbed &&
			(st.Broker == model.Kafka || e.From == st.Service || e.From == "?") && matches()
	case flowyard.S3Output:
		if e.Kind != "s3" || e.From == Envyard || e.To != "("+st.Bucket+")" || !model.Matches(st.Key, e.Path) {
			return false
		}
		d, _ := objectDiff(st, e.Headers, e.Request, vars)
		return d == ""
	}
	return false
}
