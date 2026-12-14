package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

const (
	moneySchema = `{"type":"record","name":"Money","namespace":"a","fields":[{"name":"v","type":{"type":"bytes","logicalType":"decimal","precision":8,"scale":2}}]}`
	orderSchema = `{"type":"record","name":"Order","namespace":"a","fields":[{"name":"id","type":"string"},{"name":"total","type":"a.Money"}]}`
	protoSchema = `syntax = "proto3"; message A { string x = 1; } message B { int64 user_id = 1; }`
	flatSchema  = `{"type":"record","name":"Flat","fields":[{"name":"n","type":"int"}]}`
)

// fakeRegistry knows schema 1 (Order, which references Money), 2 (an unknown type), 3 (JSON Schema) and 7 (what is registered).
func fakeRegistry(t *testing.T) (*Agent, *[]string) {
	var calls []string
	answers := map[string]any{
		"GET /schemas/ids/1":              map[string]any{"schema": orderSchema, "references": []any{map[string]any{"name": "a.Money", "subject": "money", "version": 4}}},
		"GET /subjects/money/versions/4":  map[string]any{"schema": moneySchema},
		"GET /schemas/ids/2":              map[string]any{"schema": "?", "schemaType": "THRIFT"},
		"GET /schemas/ids/3":              map[string]any{"schema": "{}", "schemaType": "JSON"},
		"GET /schemas/ids/7":              map[string]any{"schema": flatSchema},
		"GET /schemas/ids/8":              map[string]any{"schema": protoSchema, "schemaType": "PROTOBUF"},
		"POST /subjects/p-value/versions": map[string]any{"id": 8},
		"POST /subjects/t-value/versions": map[string]any{"id": 7},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := r.Method + " " + r.URL.Path
		calls = append(calls, call)
		if a, ok := answers[call]; ok {
			_ = json.NewEncoder(w).Encode(a)
			return
		}
		http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	a := NewAgent("ns", nil)
	a.Registry = srv.URL
	return a, &calls
}

func TestAvroMessages(t *testing.T) {
	a, calls := fakeRegistry(t)
	ctx := context.Background()

	b, err := a.encode(ctx, "t", &agentapi.Schema{Type: agentapi.Avro, Text: flatSchema}, []byte(`{"n": 5}`))
	if err != nil || fmt.Sprint(b) != "[0 0 0 0 7 10]" {
		t.Fatalf("encoded %v, %v", b, err)
	}
	for range 2 {
		if got, err := a.decode(ctx, "t", b); err != nil || got != `{"n":5}` {
			t.Fatalf("decoded %s, %v", got, err)
		}
	}
	if len(*calls) != 2 {
		t.Errorf("schemas are asked for once: %v", *calls)
	}

	// Order{id: "x", total: {v: 1.00}}
	if got, err := a.decode(ctx, "t", []byte{0, 0, 0, 0, 1, 2, 'x', 2, 100}); err != nil || got != `{"id":"x","total":{"v":1.00}}` {
		t.Errorf("with a reference: %s, %v", got, err)
	}
	if got, err := a.decode(ctx, "t", append([]byte{0, 0, 0, 0, 3}, `{"a":1}`...)); err != nil || got != `{"a":1}` {
		t.Errorf("JSON Schema: %s, %v", got, err)
	}
	if got, err := a.decode(ctx, "t", []byte(`{"plain":true}`)); err != nil || got != `{"plain":true}` {
		t.Errorf("plain JSON: %s, %v", got, err)
	}
	for id, want := range map[byte]string{2: "THRIFT", 9: "not found"} {
		if _, err := a.decode(ctx, "t", []byte{0, 0, 0, 0, id, 1}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("schema %d: %v", id, err)
		}
	}
	if _, err := a.encode(ctx, "t", &agentapi.Schema{Type: agentapi.Avro, Text: flatSchema}, []byte(`{"n": "x"}`)); err == nil {
		t.Error("an invalid message was encoded")
	}
	if b, err := a.encode(ctx, "t", nil, []byte(`{"n": 5}`)); err != nil || string(b) != `{"n": 5}` {
		t.Errorf("without a schema: %s, %v", b, err)
	}
}

func TestProtobufMessages(t *testing.T) {
	a, _ := fakeRegistry(t)
	ctx := context.Background()
	schema := &agentapi.Schema{Type: agentapi.Protobuf, Text: protoSchema, Message: "B"}
	b, err := a.encode(ctx, "p", schema, []byte(`{"userId": 5}`))
	if err != nil || fmt.Sprint(b) != "[0 0 0 0 8 2 2 8 5]" { // id 8, one index: 1, field 1 = 5
		t.Fatalf("encoded %v, %v", b, err)
	}
	if got, err := a.decode(ctx, "t", b); err != nil || got != `{"userId":5}` {
		t.Errorf("decoded %s, %v", got, err)
	}
	if _, err := a.encode(ctx, "p", &agentapi.Schema{Type: agentapi.Protobuf, Text: protoSchema, Message: "C"}, []byte(`{}`)); err == nil {
		t.Error("an unknown message was encoded")
	}
}

// An imported file is registered first, and the message keeps a reference to it.
func TestProtobufImports(t *testing.T) {
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var s registrySchema
		_ = json.Unmarshal(b, &s)
		calls = append(calls, fmt.Sprint(r.URL.EscapedPath(), s.References))
		_, _ = w.Write([]byte(`{"id": 4, "version": 3}`))
	}))
	defer srv.Close()
	a := NewAgent("ns", nil)
	a.Registry = srv.URL
	schema := &agentapi.Schema{Type: agentapi.Protobuf, Imports: []string{"c/money.proto"},
		Text:  `syntax = "proto3"; import "c/money.proto"; message A { c.Money m = 1; }`,
		Files: []agentapi.SchemaFile{{Name: "c/money.proto", Text: `syntax = "proto3"; package c; message Money { int32 v = 1; }`}}}
	b, err := a.encode(context.Background(), "t", schema, []byte(`{"m": {"v": 5}}`))
	if err != nil || fmt.Sprint(b) != "[0 0 0 0 4 0 10 2 8 5]" {
		t.Fatalf("%v %v", b, err)
	}
	want := []string{"/subjects/c%2Fmoney.proto/versions[]", "/subjects/c%2Fmoney.proto[]", "/subjects/t-value/versions[{c/money.proto c/money.proto 3}]"}
	if !slices.Equal(calls, want) {
		t.Errorf("calls = %q", calls)
	}
}

func TestMessagesWithoutRegistry(t *testing.T) {
	a := NewAgent("ns", nil) // it has none
	ctx := context.Background()
	for name, c := range map[string]struct {
		schema agentapi.Schema
		json   string
		bytes  string
	}{
		"protobuf": {agentapi.Schema{Type: agentapi.Protobuf, Text: protoSchema, Message: "B", Raw: true}, `{"userId":5}`, "[8 5]"},
		"avro":     {agentapi.Schema{Type: agentapi.Avro, Text: flatSchema, Raw: true}, `{"n":0}`, "[0]"},
	} {
		b, err := a.encode(ctx, name, &c.schema, []byte(c.json))
		if err != nil || fmt.Sprint(b) != c.bytes {
			t.Errorf("%s: encoded %v, %v", name, b, err)
		}
		set := httptest.NewRecorder()
		body, _ := json.Marshal(agentapi.RawRequest{Topics: map[string]agentapi.Schema{name: c.schema}})
		a.Handler().ServeHTTP(set, httptest.NewRequest("POST", "/kafka/raw", bytes.NewReader(body)))
		if set.Code != http.StatusNoContent {
			t.Fatalf("%d %s", set.Code, set.Body)
		}
		if got, err := a.decode(ctx, name, b); err != nil || got != c.json {
			t.Errorf("%s: decoded %s, %v", name, got, err)
		}
		if got, err := a.decode(ctx, name, nil); err != nil || got != "" {
			t.Errorf("%s: a tombstone is %q, %v", name, got, err)
		}
		// protobuf: a message without values
		if _, err := a.decode(ctx, name, []byte{}); (err == nil) != (name == "protobuf") {
			t.Errorf("%s: an empty value: %v", name, err)
		}
	}
}
