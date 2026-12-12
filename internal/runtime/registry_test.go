package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const (
	moneySchema = `{"type":"record","name":"Money","namespace":"a","fields":[{"name":"v","type":{"type":"bytes","logicalType":"decimal","precision":8,"scale":2}}]}`
	orderSchema = `{"type":"record","name":"Order","namespace":"a","fields":[{"name":"id","type":"string"},{"name":"total","type":"a.Money"}]}`
	flatSchema  = `{"type":"record","name":"Flat","fields":[{"name":"n","type":"int"}]}`
)

// fakeRegistry knows schema 1 (Order, which references Money), 2 (Protobuf), 3 (JSON Schema) and 7 (what is registered).
func fakeRegistry(t *testing.T) (*Agent, *[]string) {
	var calls []string
	answers := map[string]any{
		"GET /schemas/ids/1":              map[string]any{"schema": orderSchema, "references": []any{map[string]any{"name": "a.Money", "subject": "money", "version": 4}}},
		"GET /subjects/money/versions/4":  map[string]any{"schema": moneySchema},
		"GET /schemas/ids/2":              map[string]any{"schema": "message X {}", "schemaType": "PROTOBUF"},
		"GET /schemas/ids/3":              map[string]any{"schema": "{}", "schemaType": "JSON"},
		"GET /schemas/ids/7":              map[string]any{"schema": flatSchema},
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

	b, err := a.encode(ctx, "t", flatSchema, []byte(`{"n": 5}`))
	if err != nil || fmt.Sprint(b) != "[0 0 0 0 7 10]" {
		t.Fatalf("encoded %v, %v", b, err)
	}
	for range 2 {
		if got, err := a.decode(ctx, b); err != nil || got != `{"n":5}` {
			t.Fatalf("decoded %s, %v", got, err)
		}
	}
	if len(*calls) != 2 {
		t.Errorf("schemas are asked for once: %v", *calls)
	}

	// Order{id: "x", total: {v: 1.00}}
	if got, err := a.decode(ctx, []byte{0, 0, 0, 0, 1, 2, 'x', 2, 100}); err != nil || got != `{"id":"x","total":{"v":1.00}}` {
		t.Errorf("with a reference: %s, %v", got, err)
	}
	if got, err := a.decode(ctx, append([]byte{0, 0, 0, 0, 3}, `{"a":1}`...)); err != nil || got != `{"a":1}` {
		t.Errorf("JSON Schema: %s, %v", got, err)
	}
	if got, err := a.decode(ctx, []byte(`{"plain":true}`)); err != nil || got != `{"plain":true}` {
		t.Errorf("plain JSON: %s, %v", got, err)
	}
	for id, want := range map[byte]string{2: "PROTOBUF", 9: "not found"} {
		if _, err := a.decode(ctx, []byte{0, 0, 0, 0, id, 1}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("schema %d: %v", id, err)
		}
	}
	if _, err := a.encode(ctx, "t", flatSchema, []byte(`{"n": "x"}`)); err == nil {
		t.Error("an invalid message was encoded")
	}
	if b, err := a.encode(ctx, "t", "", []byte(`{"n": 5}`)); err != nil || string(b) != `{"n": 5}` {
		t.Errorf("without a schema: %s, %v", b, err)
	}
}
