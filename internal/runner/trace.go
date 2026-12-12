package runner

import (
	"slices"
	"sort"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/runtime"
)

// StepResult is one line of a scenario and how it went.
type StepResult struct {
	Line int
	Text string
	Role string // "mock", "when", "then"
	OK   bool
	Msg  string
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

// Event is something that happened after the trigger: an HTTP call seen by a proxy or a Kafka message.
type Event struct {
	Time     time.Time
	Kind     string // "http" or "kafka"
	From, To string // services; To is "(topic)" for messages; From is "envyard" for the trigger
	Method   string
	Path     string
	Status   int
	Headers  map[string]string // of the request or message
	Request  string
	Response string
	Topic    string
	Stubbed  bool // answered (or, for a message, published) by a Mock line
	Error    string
	Verdict  Verdict
	Lines    []int // .flowyard lines that describe it
}

// Envyard is how the agent appears as a caller.
const Envyard = "envyard"

// trace collects every recorded call and message after the trigger and relates them to the scenario's lines.
// It is best effort: a report must not fail a scenario.
func (r *Runner) trace(s *flowyard.Scenario, topics []string, since time.Time, vars jsonmatch.Vars) []Event {
	var evs []Event
	for _, svc := range r.Recorded {
		recs, err := r.Agent.Records(svc)
		if err != nil {
			continue
		}
		for _, rec := range recs {
			from := rec.Caller
			switch {
			case from == runtime.AgentName:
				from = Envyard
			case from == "":
				from = "unknown " + rec.RemoteIP
			}
			evs = append(evs, Event{Time: rec.Time, Kind: "http", From: from, To: svc, Method: rec.Method,
				Path: rec.Path, Status: rec.Status, Headers: rec.RequestHeaders, Request: rec.RequestBody, Response: rec.ResponseBody,
				Stubbed: rec.Stubbed, Error: rec.Error})
		}
	}
	for _, t := range topics {
		msgs, err := r.Agent.Messages(t)
		if err != nil {
			continue
		}
		for _, m := range msgs {
			from := r.publisher(s, t)
			if m.Mocked {
				from = Envyard
			}
			evs = append(evs, Event{Time: m.Time, Kind: "kafka", From: from, To: "(" + t + ")",
				Topic: t, Headers: m.Headers, Request: m.Value, Error: m.Error, Stubbed: m.Mocked})
		}
	}
	if s.When != nil && s.When.Kind == flowyard.KafkaInput {
		// the trigger itself is a message published by Envyard: it is the first one on its topic
		for i := range evs {
			if evs[i].Kind == "kafka" && evs[i].Topic == s.When.Topic && !evs[i].Stubbed {
				evs[i].From = Envyard
				break
			}
		}
	}

	for i := range evs {
		e := &evs[i]
		e.Verdict = Unverified
		if s.When != nil && isTrigger(*s.When, *e) {
			e.Verdict, e.Lines = Trigger, []int{s.When.Line}
			continue
		}
		for _, st := range s.Thens {
			if describes(st, *e, vars) {
				e.Lines = append(e.Lines, st.Line)
				if st.Negated {
					e.Verdict = Forbidden
				} else if e.Verdict != Forbidden {
					e.Verdict = Verified
				}
			}
		}
	}
	sort.SliceStable(evs, func(i, j int) bool { return evs[i].Time.Before(evs[j].Time) })
	return evs
}

// publisher returns who publishes a topic: the service a Then names, else whoever declares it in the catalog.
func (r *Runner) publisher(s *flowyard.Scenario, topic string) string {
	for _, st := range s.Thens {
		if st.Kind == flowyard.KafkaOutput && st.Topic == topic {
			return st.Service
		}
	}
	for _, name := range r.LW.Names() {
		if _, ok := r.LW.Services[name].Manifest.PublishesTopic(topic); ok &&
			(slices.Contains(r.Recorded, name) || slices.Contains(r.Workers, name)) {
			return name
		}
	}
	return "?"
}

func isTrigger(w flowyard.Step, e Event) bool {
	switch w.Kind {
	case flowyard.HTTPRequest:
		return e.Kind == "http" && e.From == Envyard && e.To == w.Target && e.Method == w.Method && samePath(w.Path, e.Path)
	case flowyard.KafkaInput:
		return e.Kind == "kafka" && e.From == Envyard && e.Topic == w.Topic && !e.Stubbed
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
	case flowyard.KafkaOutput:
		return e.Kind == "kafka" && e.Topic == st.Topic && !e.Stubbed && matches()
	}
	return false
}
