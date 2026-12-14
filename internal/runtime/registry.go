package runtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/avrojson"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/protomsg"
)

// Messages written with a Schema Registry start with a zero byte and the 4-byte id of their schema.
const registryHeader = 5

// codec converts between the JSON of a message and its bytes after the registry header.
type codec interface {
	decode(data []byte) (any, error)
	encode(v any) ([]byte, error)
	// raw messages are those of topics without a registry
	decodeRaw(data []byte) (any, error)
	encodeRaw(v any) ([]byte, error)
}

type avroCodec struct{ schema avro.Schema }

func (c avroCodec) decode(data []byte) (any, error) { return avrojson.Decode(c.schema, data) }
func (c avroCodec) encode(v any) ([]byte, error)    { return avrojson.Encode(c.schema, v) }

func (c avroCodec) decodeRaw(data []byte) (any, error) { return c.decode(data) }
func (c avroCodec) encodeRaw(v any) ([]byte, error)    { return c.encode(v) }

// protoCodec reads any message of the file and writes one of them.
type protoCodec struct {
	file    protoreflect.FileDescriptor
	message protoreflect.MessageDescriptor
}

func (c protoCodec) decode(data []byte) (any, error) { return protomsg.Decode(c.file, data) }
func (c protoCodec) encode(v any) ([]byte, error)    { return protomsg.Encode(c.message, v) }

func (c protoCodec) decodeRaw(data []byte) (any, error) { return protomsg.DecodeRaw(c.message, data) }
func (c protoCodec) encodeRaw(v any) ([]byte, error)    { return protomsg.EncodeRaw(c.message, v) }

// jsonCodec is for JSON Schema: the messages are plain JSON.
type jsonCodec struct{}

func (jsonCodec) decode(data []byte) (any, error) { return jsonmatch.Decode(string(data)) }
func (jsonCodec) encode(v any) ([]byte, error)    { return json.Marshal(v) }

func (c jsonCodec) decodeRaw(data []byte) (any, error) { return c.decode(data) }
func (c jsonCodec) encodeRaw(v any) ([]byte, error)    { return c.encode(v) }

func newCodec(s agentapi.Schema, refs []reference) (codec, error) {
	switch s.Type {
	case "", agentapi.Avro:
		var texts []string
		for _, r := range refs {
			texts = append(texts, r.schema)
		}
		schema, err := avrojson.Parse(s.Text, texts...)
		return avroCodec{schema}, err
	case agentapi.Protobuf:
		imports := map[string]string{}
		for _, r := range refs {
			imports[r.name] = r.schema
		}
		f, err := protomsg.Parse(s.Text, imports)
		if err != nil {
			return nil, err
		}
		m, err := protomsg.Message(f, s.Message)
		return protoCodec{f, m}, err
	case "JSON":
		return jsonCodec{}, nil
	}
	return nil, fmt.Errorf("%s messages are not supported", s.Type)
}

// schemaCache keeps what the registry said: the schema of an id never changes.
type schemaCache struct {
	mu         sync.Mutex
	byID       map[uint32]codec
	registered map[string]registered // by topic and schema
	raw        map[string]codec      // by topic
}

type registered struct {
	id    uint32
	codec codec
}

// decode returns the JSON of a message value. Values that do not come from a registry are returned as they are,
// except on raw topics.
func (a *Agent) decode(ctx context.Context, topic string, value []byte) (string, error) {
	a.schemas.mu.Lock()
	raw := a.schemas.raw[topic]
	a.schemas.mu.Unlock()
	if raw != nil && value != nil { // nil: it deletes the key
		v, err := raw.decodeRaw(value)
		if err != nil {
			return "", fmt.Errorf("it does not match the contract of the topic, which has no registry: %w", err)
		}
		b, err := json.Marshal(v)
		return string(b), err
	}
	if len(value) < registryHeader || value[0] != 0 {
		return string(value), nil
	}
	id := binary.BigEndian.Uint32(value[1:registryHeader])
	c, err := a.codecByID(ctx, id)
	if err != nil {
		return "", fmt.Errorf("schema %d: %w", id, err)
	}
	v, err := c.decode(value[registryHeader:])
	if err != nil {
		return "", fmt.Errorf("it does not match its schema (id %d): %w", id, err)
	}
	b, err := json.Marshal(v)
	return string(b), err
}

// encode returns the bytes to publish for a JSON value: itself or, with a schema, what it says.
func (a *Agent) encode(ctx context.Context, topic string, schema *agentapi.Schema, value []byte) ([]byte, error) {
	if schema == nil {
		return value, nil
	}
	v, err := jsonmatch.Decode(string(value))
	if err != nil {
		return nil, err
	}
	if schema.Raw {
		c, err := newCodec(*schema, filesOf(*schema))
		if err != nil {
			return nil, err
		}
		return c.encodeRaw(v)
	}
	id, c, err := a.register(ctx, topic, schema)
	if err != nil {
		return nil, err
	}
	body, err := c.encode(v)
	if err != nil {
		return nil, err
	}
	return append(binary.BigEndian.AppendUint32([]byte{0}, id), body...), nil
}

// register adds a schema to the registry for the values of a topic, as the usual serializers do.
func (a *Agent) register(ctx context.Context, topic string, schema *agentapi.Schema) (uint32, codec, error) {
	files, _ := json.Marshal(schema.Files)
	key := strings.Join([]string{topic, schema.Type, schema.Message, schema.Text, string(files)}, "\n")
	a.schemas.mu.Lock()
	r, ok := a.schemas.registered[key]
	a.schemas.mu.Unlock()
	if ok {
		return r.id, r.codec, nil
	}
	c, err := newCodec(*schema, filesOf(*schema))
	if err != nil {
		return 0, nil, err
	}
	// imports go first, with their path as the subject: that is what the usual serializers do
	versions := map[string]int{}
	post := func(path, text string, imports []string, out any) error {
		req := registrySchema{Type: schema.Type, Schema: text}
		for _, i := range imports {
			req.References = append(req.References, registryReference{Name: i, Subject: i, Version: versions[i]})
		}
		body, _ := json.Marshal(req)
		return a.registry(ctx, http.MethodPost, "/subjects/"+path, body, out)
	}
	for _, f := range schema.Files {
		var res struct {
			Version int `json:"version"`
		}
		subject := url.PathEscape(f.Name)
		err := post(subject+"/versions", f.Text, f.Imports, &struct{}{})
		if err == nil {
			err = post(subject, f.Text, f.Imports, &res) // which version it is
		}
		if err != nil {
			return 0, nil, fmt.Errorf("%s: %w", f.Name, err)
		}
		versions[f.Name] = res.Version
	}
	var res struct {
		ID uint32 `json:"id"`
	}
	if err := post(url.PathEscape(topic+"-value")+"/versions", schema.Text, schema.Imports, &res); err != nil {
		return 0, nil, err
	}
	a.schemas.mu.Lock()
	defer a.schemas.mu.Unlock()
	if a.schemas.registered == nil {
		a.schemas.registered = map[string]registered{}
	}
	a.schemas.registered[key] = registered{res.ID, c}
	return res.ID, c, nil
}

// handleRaw replaces the topics without a registry.
func (a *Agent) handleRaw(w http.ResponseWriter, r *http.Request) {
	var req agentapi.RawRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	raw := map[string]codec{}
	for topic, s := range req.Topics {
		c, err := newCodec(s, filesOf(s))
		if err != nil {
			fail(w, http.StatusBadRequest, fmt.Errorf("messages of %s: %w", topic, err))
			return
		}
		raw[topic] = c
	}
	a.schemas.mu.Lock()
	a.schemas.raw = raw
	a.schemas.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// handleSchema registers a schema before the services run.
func (a *Agent) handleSchema(w http.ResponseWriter, r *http.Request) {
	var req agentapi.SchemaRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	// the registry just started, like Kafka in handleTopics
	for a.Registry != "" {
		var subjects []string
		err := a.registry(ctx, http.MethodGet, "/subjects", nil, &subjects)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			fail(w, http.StatusBadGateway, err)
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
	if _, _, err := a.register(ctx, req.Topic, &req.Schema); err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

type registrySchema struct {
	Type       string              `json:"schemaType,omitempty"` // empty: AVRO
	Schema     string              `json:"schema"`
	References []registryReference `json:"references,omitempty"`
}

type registryReference struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

// reference is a schema another one uses: by type name in Avro, by import path in Protobuf.
type reference struct{ name, schema string }

func filesOf(s agentapi.Schema) []reference {
	var out []reference
	for _, f := range s.Files {
		out = append(out, reference{f.Name, f.Text})
	}
	return out
}

func (a *Agent) codecByID(ctx context.Context, id uint32) (codec, error) {
	a.schemas.mu.Lock()
	c, ok := a.schemas.byID[id]
	a.schemas.mu.Unlock()
	if ok {
		return c, nil
	}
	var res registrySchema
	if err := a.registry(ctx, http.MethodGet, fmt.Sprintf("/schemas/ids/%d", id), nil, &res); err != nil {
		return nil, err
	}
	refs, err := a.references(ctx, res, 0)
	if err != nil {
		return nil, err
	}
	if c, err = newCodec(agentapi.Schema{Type: res.Type, Text: res.Schema}, refs); err != nil {
		return nil, err
	}
	a.schemas.mu.Lock()
	defer a.schemas.mu.Unlock()
	if a.schemas.byID == nil {
		a.schemas.byID = map[uint32]codec{}
	}
	a.schemas.byID[id] = c
	return c, nil
}

// references returns the schemas that another one uses, dependencies first.
func (a *Agent) references(ctx context.Context, s registrySchema, depth int) ([]reference, error) {
	if depth > 20 {
		return nil, errors.New("too many nested references")
	}
	var out []reference
	for _, ref := range s.References {
		var r registrySchema
		path := fmt.Sprintf("/subjects/%s/versions/%d", url.PathEscape(ref.Subject), ref.Version)
		if err := a.registry(ctx, http.MethodGet, path, nil, &r); err != nil {
			return nil, err
		}
		nested, err := a.references(ctx, r, depth+1)
		if err != nil {
			return nil, err
		}
		for _, n := range append(nested, reference{ref.Name, r.Schema}) {
			if !slices.Contains(out, n) { // two references may share a third
				out = append(out, n)
			}
		}
	}
	return out, nil
}

func (a *Agent) registry(ctx context.Context, method, path string, body []byte, out any) error {
	if a.Registry == "" {
		return errors.New("there is no Schema Registry in this flow")
	}
	req, err := http.NewRequestWithContext(ctx, method, a.Registry+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return fmt.Errorf("schema registry: %w", err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("schema registry: %s: %s", resp.Status, bytes.TrimSpace(b))
	}
	return json.Unmarshal(b, out)
}
