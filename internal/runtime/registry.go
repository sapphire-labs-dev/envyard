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
	"sync"

	"github.com/hamba/avro/v2"

	"github.com/sapphire-labs-dev/envyard/internal/avrojson"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

// Messages written with a Schema Registry start with a zero byte and the 4-byte id of their schema.
const registryHeader = 5

// schemaCache keeps what the registry said: the schema of an id never changes.
type schemaCache struct {
	mu   sync.Mutex
	byID map[uint32]registered
	ids  map[string]uint32 // subject + schema -> id
}

// registered is a schema of the registry. Schema is nil for JSON Schema, whose messages are plain JSON.
type registered struct {
	schema avro.Schema
}

// decode returns the JSON of a message value. Values that do not come from a registry are returned as they are.
func (a *Agent) decode(ctx context.Context, value []byte) (string, error) {
	if len(value) < registryHeader || value[0] != 0 {
		return string(value), nil
	}
	id := binary.BigEndian.Uint32(value[1:registryHeader])
	s, err := a.schemaByID(ctx, id)
	if err != nil {
		return "", err
	}
	if s.schema == nil {
		return string(value[registryHeader:]), nil
	}
	v, err := avrojson.Decode(s.schema, value[registryHeader:])
	if err != nil {
		return "", fmt.Errorf("it does not match its Avro schema (id %d): %w", id, err)
	}
	b, err := json.Marshal(v)
	return string(b), err
}

// encode returns the bytes to publish for a JSON value: itself or, with a schema, Avro registered for the topic.
func (a *Agent) encode(ctx context.Context, topic, schema string, value []byte) ([]byte, error) {
	if schema == "" {
		return value, nil
	}
	id, s, err := a.codec(ctx, topic, schema)
	if err != nil {
		return nil, err
	}
	v, err := jsonmatch.Decode(string(value))
	if err != nil {
		return nil, err
	}
	body, err := avrojson.Encode(s, v)
	if err != nil {
		return nil, err
	}
	return append(binary.BigEndian.AppendUint32([]byte{0}, id), body...), nil
}

// codec registers a schema for the values of a topic, as the usual serializers do, and returns its id.
func (a *Agent) codec(ctx context.Context, topic, schema string) (uint32, avro.Schema, error) {
	if schema == "" {
		return 0, nil, nil
	}
	s, err := avrojson.Parse(schema)
	if err != nil {
		return 0, nil, err
	}
	key := topic + "\n" + schema
	a.schemas.mu.Lock()
	id, ok := a.schemas.ids[key]
	a.schemas.mu.Unlock()
	if ok {
		return id, s, nil
	}
	body, _ := json.Marshal(map[string]string{"schema": schema})
	var res struct {
		ID uint32 `json:"id"`
	}
	if err := a.registry(ctx, http.MethodPost, "/subjects/"+url.PathEscape(topic+"-value")+"/versions", body, &res); err != nil {
		return 0, nil, err
	}
	a.schemas.mu.Lock()
	defer a.schemas.mu.Unlock()
	if a.schemas.ids == nil {
		a.schemas.ids = map[string]uint32{}
	}
	a.schemas.ids[key] = res.ID
	return res.ID, s, nil
}

type registrySchema struct {
	Type       string `json:"schemaType"` // empty: AVRO
	Schema     string `json:"schema"`
	References []struct {
		Subject string `json:"subject"`
		Version int    `json:"version"`
	} `json:"references"`
}

func (a *Agent) schemaByID(ctx context.Context, id uint32) (registered, error) {
	a.schemas.mu.Lock()
	s, ok := a.schemas.byID[id]
	a.schemas.mu.Unlock()
	if ok {
		return s, nil
	}
	var res registrySchema
	if err := a.registry(ctx, http.MethodGet, fmt.Sprintf("/schemas/ids/%d", id), nil, &res); err != nil {
		return s, fmt.Errorf("schema %d: %w", id, err)
	}
	switch res.Type {
	case "", "AVRO":
		refs, err := a.references(ctx, res, 0)
		if err != nil {
			return s, fmt.Errorf("schema %d: %w", id, err)
		}
		if s.schema, err = avrojson.Parse(res.Schema, refs...); err != nil {
			return s, fmt.Errorf("schema %d: %w", id, err)
		}
	case "JSON":
	default:
		return s, fmt.Errorf("schema %d is %s: only Avro and JSON messages can be read", id, res.Type)
	}
	a.schemas.mu.Lock()
	defer a.schemas.mu.Unlock()
	if a.schemas.byID == nil {
		a.schemas.byID = map[uint32]registered{}
	}
	a.schemas.byID[id] = s
	return s, nil
}

// references returns the schemas that another one uses, dependencies first.
func (a *Agent) references(ctx context.Context, s registrySchema, depth int) ([]string, error) {
	if depth > 20 {
		return nil, errors.New("too many nested references")
	}
	var out []string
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
		for _, schema := range append(nested, r.Schema) {
			if !slices.Contains(out, schema) { // two references may share a third
				out = append(out, schema)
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
