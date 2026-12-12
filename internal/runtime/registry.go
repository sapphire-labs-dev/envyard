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
}

type avroCodec struct{ schema avro.Schema }

func (c avroCodec) decode(data []byte) (any, error) { return avrojson.Decode(c.schema, data) }
func (c avroCodec) encode(v any) ([]byte, error)    { return avrojson.Encode(c.schema, v) }

// protoCodec reads any message of the file and writes one of them.
type protoCodec struct {
	file    protoreflect.FileDescriptor
	message protoreflect.MessageDescriptor
}

func (c protoCodec) decode(data []byte) (any, error) { return protomsg.Decode(c.file, data) }
func (c protoCodec) encode(v any) ([]byte, error)    { return protomsg.Encode(c.message, v) }

// jsonCodec is for JSON Schema: the messages are plain JSON.
type jsonCodec struct{}

func (jsonCodec) decode(data []byte) (any, error) { return jsonmatch.Decode(string(data)) }
func (jsonCodec) encode(v any) ([]byte, error)    { return json.Marshal(v) }

func newCodec(s Schema, refs []reference) (codec, error) {
	switch s.Type {
	case "", Avro:
		var texts []string
		for _, r := range refs {
			texts = append(texts, r.schema)
		}
		schema, err := avrojson.Parse(s.Text, texts...)
		return avroCodec{schema}, err
	case Protobuf:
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
}

type registered struct {
	id    uint32
	codec codec
}

// decode returns the JSON of a message value. Values that do not come from a registry are returned as they are.
func (a *Agent) decode(ctx context.Context, value []byte) (string, error) {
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
func (a *Agent) encode(ctx context.Context, topic string, schema *Schema, value []byte) ([]byte, error) {
	if schema == nil {
		return value, nil
	}
	id, c, err := a.register(ctx, topic, schema)
	if err != nil {
		return nil, err
	}
	v, err := jsonmatch.Decode(string(value))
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
func (a *Agent) register(ctx context.Context, topic string, schema *Schema) (uint32, codec, error) {
	key := strings.Join([]string{topic, schema.Type, schema.Message, schema.Text}, "\n")
	a.schemas.mu.Lock()
	r, ok := a.schemas.registered[key]
	a.schemas.mu.Unlock()
	if ok {
		return r.id, r.codec, nil
	}
	c, err := newCodec(*schema, nil)
	if err != nil {
		return 0, nil, err
	}
	body, _ := json.Marshal(map[string]string{"schema": schema.Text, "schemaType": schema.Type})
	var res struct {
		ID uint32 `json:"id"`
	}
	if err := a.registry(ctx, http.MethodPost, "/subjects/"+url.PathEscape(topic+"-value")+"/versions", body, &res); err != nil {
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

// handleSchema registers a schema before the services run.
func (a *Agent) handleSchema(w http.ResponseWriter, r *http.Request) {
	var req SchemaRequest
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
	Type       string `json:"schemaType"` // empty: AVRO
	Schema     string `json:"schema"`
	References []struct {
		Name    string `json:"name"`
		Subject string `json:"subject"`
		Version int    `json:"version"`
	} `json:"references"`
}

// reference is a schema another one uses: by type name in Avro, by import path in Protobuf.
type reference struct{ name, schema string }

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
	if c, err = newCodec(Schema{Type: res.Type, Text: res.Schema}, refs); err != nil {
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
