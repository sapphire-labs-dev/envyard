package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/contract"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// installStubs replaces what every proxy answers or breaks (grouped by service) and the Kafka mocks with the Mock and
// Fault lines given.
func (r *Runner) installStubs(steps []flowyard.Step, vars jsonmatch.Vars) error {
	var mocks []agentapi.KafkaMock
	stubs, faults := map[string][]agentapi.Stub{}, map[string]agentapi.Fault{}
	for _, st := range steps {
		st = ready(st, vars)
		switch st.Kind {
		case flowyard.KafkaMock:
			m, err := r.kafkaMock(st, vars)
			if err != nil {
				return err
			}
			mocks = append(mocks, m)
		case flowyard.HTTPMock:
			stub := agentapi.Stub{Method: st.Method, Path: st.Path, Status: st.Status, Headers: st.Headers}
			if st.HasBody {
				stub.Body, stub.Raw = bodyOf(st)
				if err := r.encode(st.Service, st.Method, st.Path, st.Status, &stub.Body, &stub.Raw, &stub.Headers); err != nil {
					return fmt.Errorf("line %d: %w", st.Line, err)
				}
			}
			stubs[st.Service] = append(stubs[st.Service], stub)
		case flowyard.Fault:
			faults[st.Service] = withFault(faults[st.Service], st)
		}
	}
	for svc := range r.stubbed { // remove those of the previous scenario
		if _, ok := stubs[svc]; !ok {
			stubs[svc] = nil
		}
	}
	for svc := range r.faulty {
		if _, ok := faults[svc]; !ok {
			faults[svc] = agentapi.Fault{}
		}
	}
	for _, svc := range model.SortedKeys(stubs) {
		if err := r.deployed("Mock", svc, len(stubs[svc]) > 0); err != nil {
			return err
		}
		if err := r.Agent.Stubs(svc, stubs[svc]); err != nil {
			return fmt.Errorf("Mock [%s]: %v", svc, err)
		}
		keep(r.stubbed, svc, len(stubs[svc]) > 0)
	}
	for _, svc := range model.SortedKeys(faults) {
		f := faults[svc]
		some := f.DelayMS > 0 || f.Unreachable || f.Status > 0
		if !some && !r.faulty[svc] {
			continue
		}
		if err := r.deployed("Fault", svc, some); err != nil {
			return err
		}
		if err := r.Agent.Fault(svc, f); err != nil {
			return fmt.Errorf("Fault [%s]: %v", svc, err)
		}
		keep(r.faulty, svc, some)
	}
	if len(mocks) > 0 || r.mocking {
		if err := r.Agent.KafkaMocks(mocks); err != nil {
			return fmt.Errorf("Mock on Kafka: %v", err)
		}
		r.mocking = len(mocks) > 0
	}
	return nil
}

// bodyOf is what a step sends: JSON or, when it is raw, its bytes.
func bodyOf(st flowyard.Step) (body json.RawMessage, raw []byte) {
	if st.Raw {
		raw, _ = st.RawBytes() // the parser made sure that they can be read
		return nil, append([]byte{}, raw...)
	}
	body, _ = json.Marshal(st.Body)
	return body, nil
}

func keep(set map[string]bool, name string, in bool) {
	if in {
		set[name] = true
	} else {
		delete(set, name)
	}
}

func (r *Runner) deployed(what, svc string, needed bool) error {
	if needed && !slices.Contains(r.Recorded, svc) {
		return fmt.Errorf("%s [%s]: the service is not deployed in this flow (no service of the flow calls it)", what, svc)
	}
	return nil
}

// withFault adds a Fault line to those above: a service may be slow and then answer an error.
func withFault(f agentapi.Fault, st flowyard.Step) agentapi.Fault {
	switch {
	case st.Ends:
		return agentapi.Fault{}
	case st.Delay > 0:
		f.DelayMS = st.Delay.Milliseconds()
	case st.Unreachable:
		f.Unreachable, f.Status = true, 0
	default:
		f.Unreachable, f.Status, f.Headers, f.Body, f.Raw = false, st.Status, st.Headers, nil, nil
		if st.HasBody {
			f.Body, f.Raw = bodyOf(st)
		}
	}
	return f
}

func (r *Runner) kafkaMock(st flowyard.Step, vars jsonmatch.Vars) (agentapi.KafkaMock, error) {
	m := agentapi.KafkaMock{Topic: st.Topic, Headers: st.Headers, ReplyTopic: st.Reply.Topic}
	if st.HasBody {
		m.Match, _ = json.Marshal(st.Body)
	}
	reply := ready(flowyard.Step{Headers: st.Reply.Headers, Body: st.Reply.Body}, vars)
	m.ReplyHeaders = reply.Headers
	m.Reply, _ = json.Marshal(reply.Body)
	var err error
	m.ReplySchema, err = r.schema(st.Reply.Topic)
	return m, err
}

// hooks does the lines of a "Before ..." block, in order.
func (r *Runner) hooks(ctx context.Context, name string, steps []flowyard.Step, timeout time.Duration, vars jsonmatch.Vars) error {
	for _, st := range steps {
		if st.IsMock() {
			continue // installed before the hooks run
		}
		if _, err := r.perform(ctx, st, timeout, vars); err != nil {
			return fmt.Errorf("%s line %d: %v", name, st.Line, err)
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
func (r *Runner) act(st flowyard.Step, timeout time.Duration, vars jsonmatch.Vars) (*agentapi.HTTPResult, error) {
	st = ready(st, vars)
	switch st.Kind {
	case flowyard.HTTPRequest:
		svc, err := r.LW.Service(st.Target)
		if err != nil {
			return nil, err
		}
		a := agentapi.HTTPAction{Service: st.Target, Port: svc.Manifest.Port, Method: st.Method, Path: st.Path, Headers: st.Headers,
			TimeoutMS: max(timeout, agentapi.DefaultHTTPTimeout).Milliseconds()}
		if st.HasBody {
			a.Body, a.Raw = bodyOf(st)
			if err := r.encode(st.Target, st.Method, st.Path, 0, &a.Body, &a.Raw, &a.Headers); err != nil {
				return nil, err
			}
		}
		if e := contract.ProtoEndpoint(svc, st.Method, st.Path); e != nil && e.Response != "" {
			setDefault(&a.Headers, "Accept", protobufType+", application/json")
		}
		res, err := r.Agent.HTTP(a)
		r.readResponse(st.Target, st.Method, st.Path, &res)
		return &res, err
	case flowyard.MessageInput:
		b, raw := bodyOf(st)
		if st.Broker != model.Kafka || raw != nil {
			a := agentapi.ProduceAction{Topic: st.Topic, Headers: st.Headers, Value: b, Raw: raw}
			if st.Broker == model.Kafka {
				return nil, r.Agent.Produce(a)
			}
			return nil, r.Agent.Send(st.Broker, a)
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
	case flowyard.RedisExec:
		return nil, r.redisExec(st)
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
		_, err = r.Agent.SQL(agentapi.SQLRequest{URL: url, SQL: st.SQL, Script: st.Script})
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
