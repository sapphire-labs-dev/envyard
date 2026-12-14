package runner

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/contract"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// installStubs replaces the stubs of every proxy (grouped by service) and the Kafka mocks with the Mock lines given.
func (r *Runner) installStubs(steps []flowyard.Step) error {
	var mocks []agentapi.KafkaMock
	want := map[string][]agentapi.Stub{}
	for _, st := range steps {
		if st.Kind == flowyard.KafkaMock {
			m := agentapi.KafkaMock{Topic: st.Topic, Headers: st.Headers, ReplyTopic: st.Reply.Topic, ReplyHeaders: st.Reply.Headers}
			if st.HasBody {
				m.Match, _ = json.Marshal(st.Body)
			}
			m.Reply, _ = json.Marshal(st.Reply.Body)
			var err error
			if m.ReplySchema, err = r.schema(st.Reply.Topic); err != nil {
				return err
			}
			mocks = append(mocks, m)
			continue
		}
		if st.Kind != flowyard.HTTPMock {
			continue
		}
		stub := agentapi.Stub{Method: st.Method, Path: st.Path, Status: st.Status, Headers: st.Headers}
		if st.HasBody {
			stub.Body, _ = json.Marshal(st.Body)
		}
		want[st.Service] = append(want[st.Service], stub)
	}
	for svc := range r.stubbed {
		if _, ok := want[svc]; !ok {
			want[svc] = nil // remove the previous scenario's stubs
		}
	}
	for _, svc := range model.SortedKeys(want) {
		if len(want[svc]) > 0 && !slices.Contains(r.Recorded, svc) {
			return fmt.Errorf("Mock [%s]: the service is not deployed in this flow (no service of the flow calls it)", svc)
		}
		if err := r.Agent.Stubs(svc, want[svc]); err != nil {
			return fmt.Errorf("Mock [%s]: %v", svc, err)
		}
		if len(want[svc]) > 0 {
			r.stubbed[svc] = true
		} else {
			delete(r.stubbed, svc)
		}
	}
	if len(mocks) > 0 || r.mocking {
		if err := r.Agent.KafkaMocks(mocks); err != nil {
			return fmt.Errorf("Mock on Kafka: %v", err)
		}
		r.mocking = len(mocks) > 0
	}
	return nil
}

func (r *Runner) hooks(name string, steps []flowyard.Step, timeout time.Duration) error {
	for _, st := range steps {
		if st.IsMock() {
			continue // installed before the hooks run
		}
		res, err := r.act(st, timeout)
		if err != nil {
			return fmt.Errorf("%s line %d: %v", name, st.Line, err)
		}
		if res != nil && res.Status >= 400 {
			return fmt.Errorf("%s line %d: %s %s answered %d: %s", name, st.Line, st.Method, st.Path, res.Status, short(res.Body))
		}
	}
	return nil
}

// databaseURL is the connection URL of a service's database.
func (r *Runner) databaseURL(service string, lang infra.Language) (string, error) {
	svc, err := r.LW.Service(service)
	if err != nil {
		return "", err
	}
	db, name, ok := infra.DatabaseOf(svc, lang)
	if !ok {
		return "", fmt.Errorf("[%s] has no database", service)
	}
	return db.URL(service, name), nil
}

// act performs an action (HTTP call, Kafka publish or database statement) through the agent. An HTTP call waits for
// its response as long as the checks do, but never less than the default.
func (r *Runner) act(st flowyard.Step, timeout time.Duration) (*agentapi.HTTPResult, error) {
	switch st.Kind {
	case flowyard.HTTPRequest:
		svc, err := r.LW.Service(st.Target)
		if err != nil {
			return nil, err
		}
		a := agentapi.HTTPAction{Service: st.Target, Port: svc.Manifest.Port, Method: st.Method, Path: st.Path, Headers: st.Headers,
			TimeoutMS: max(timeout, agentapi.DefaultHTTPTimeout).Milliseconds()}
		if st.HasBody {
			b, _ := json.Marshal(st.Body)
			a.Body = b
		}
		res, err := r.Agent.HTTP(a)
		return &res, err
	case flowyard.MessageInput:
		b, _ := json.Marshal(st.Body)
		if st.Broker != model.Kafka {
			return nil, r.Agent.Send(st.Broker, agentapi.ProduceAction{Topic: st.Topic, Headers: st.Headers, Value: b})
		}
		schema, err := r.schema(st.Topic)
		if err != nil {
			return nil, err
		}
		return nil, r.Agent.Produce(agentapi.ProduceAction{Topic: st.Topic, Headers: st.Headers, Value: b, Schema: schema})
	case flowyard.S3Input:
		if st.File != "" {
			return nil, r.Agent.PutFile(agentapi.PutObject{Bucket: st.Bucket, Key: st.Key,
				ContentType: agentapi.ContentTypeOf(st.File), Headers: st.Headers}, st.File)
		}
		text, contentType := agentapi.ObjectText(st.Body)
		return nil, r.Agent.PutObject(agentapi.PutObject{Bucket: st.Bucket, Key: st.Key, Body: text,
			ContentType: contentType, Headers: st.Headers})
	case flowyard.MongoExec:
		url, err := r.databaseURL(st.Service, infra.Mongo)
		if err != nil {
			return nil, err
		}
		_, err = r.Agent.Mongo(agentapi.MongoRequest{URL: url, Document: st.Document})
		return nil, err
	case flowyard.SQLExec:
		url, err := r.databaseURL(st.Service, st.Language)
		if err != nil {
			return nil, err
		}
		_, err = r.Agent.SQL(agentapi.SQLRequest{URL: url, SQL: st.SQL})
		return nil, err
	}
	return nil, fmt.Errorf("line %d: not an action", st.Line)
}

func (r *Runner) schema(topic string) (*agentapi.Schema, error) { return SchemaOf(r.LW, topic) }

// SchemaOf is what messages of a topic are encoded with, or nil when they are JSON.
func SchemaOf(lw *model.LoadedWorkspace, topic string) (*agentapi.Schema, error) {
	s, evs := lw.Publisher(model.Address{Broker: model.Kafka, Name: topic})
	if s == nil {
		return nil, nil
	}
	ev := evs[0]
	raw := ev.Registry != nil && !*ev.Registry
	switch {
	case ev.Avro != "":
		text, err := contract.AvroText(contract.Of(s, ev.Avro))
		return &agentapi.Schema{Type: agentapi.Avro, Text: text, Raw: raw}, err
	case ev.Proto != "":
		files, err := contract.ProtoFiles(contract.Of(s, ev.Proto))
		if err != nil {
			return nil, err
		}
		last := len(files) - 1
		out := &agentapi.Schema{Type: agentapi.Protobuf, Text: files[last].Text, Imports: files[last].Imports, Message: ev.Message, Raw: raw}
		for _, f := range files[:last] {
			out.Files = append(out.Files, agentapi.SchemaFile(f))
		}
		return out, nil
	}
	return nil, nil
}

// rawTopics tells the agent how to read the topics without a registry.
func (r *Runner) rawTopics(topics []string) error {
	raw := map[string]agentapi.Schema{}
	for _, t := range topics {
		s, err := r.schema(t)
		if err != nil {
			return err
		}
		if s != nil && s.Raw {
			raw[t] = *s
		}
	}
	return r.Agent.RawTopics(raw)
}
