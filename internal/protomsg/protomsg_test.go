package protomsg

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"

	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

const orders = `syntax = "proto3";
package acme;
import "google/protobuf/timestamp.proto";
import "google/protobuf/wrappers.proto";
import "google/protobuf/struct.proto";
message First { string id = 1; }
message Order {
  message Item { string sku = 1; int32 quantity = 2; }
  enum Status { STATUS_UNSPECIFIED = 0; PAID = 1; }
  string order_id = 1;
  int64 total_cents = 2;
  Status status = 3;
  repeated Item items = 4;
  map<string, double> rates = 5;
  google.protobuf.Timestamp created_at = 6;
  google.protobuf.Int64Value points = 7;
  optional string note = 8;
  oneof target { string email = 9; Item gift = 10; }
  bytes raw = 11;
  google.protobuf.Struct extra = 12;
  bool express = 13;
  float weight = 14;
}`

func decodeJSON(t *testing.T, s string) any {
	t.Helper()
	v, err := jsonmatch.Decode(s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestRoundTrip(t *testing.T) {
	f, err := Parse(orders, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ message, prefix, in, out string }{
		{"", "\x00", `{"id":"a"}`, `{"id":"a"}`},
		{"Order", "\x02\x02", `{"orderId":"o-1","totalCents":9007199254740993,"status":"PAID","items":[{"sku":"a","quantity":2}],
			"rates":{"x":1.5},"createdAt":"2026-12-12T10:00:00Z","points":7,"note":"","gift":{"sku":"g"},"raw":"/wA=",
			"extra":{"k":[1,null]},"express":true,"weight":0.1}`,
			`{"orderId":"o-1","totalCents":9007199254740993,"status":"PAID","items":[{"sku":"a","quantity":2}],
			"rates":{"x":1.5},"createdAt":"2026-12-12T10:00:00Z","points":7,"note":"","gift":{"sku":"g","quantity":0},"raw":"/wA=",
			"extra":{"k":[1,null]},"express":true,"weight":0.1}`},
		{"acme.Order", "\x02\x02", `{"note":null}`,
			`{"orderId":"","totalCents":0,"status":"STATUS_UNSPECIFIED","items":[],"rates":{},"createdAt":null,"points":null,
			"note":null,"raw":"","extra":null,"express":false,"weight":0}`},
		{"Order.Item", "\x04\x02\x00", `{"quantity":1}`, `{"sku":"","quantity":1}`},
	} {
		md, err := Message(f, c.message)
		if err != nil {
			t.Fatal(err)
		}
		b, err := Encode(md, decodeJSON(t, c.in))
		if err != nil || !strings.HasPrefix(string(b), c.prefix) {
			t.Fatalf("%s: %q %v", c.message, b, err)
		}
		if got, err := Decode(f, b); err != nil || !reflect.DeepEqual(got, decodeJSON(t, c.out)) {
			t.Errorf("%s:\ngot  %v (%v)\nwant %v", c.message, got, err, decodeJSON(t, c.out))
		}
	}
}

func TestErrors(t *testing.T) {
	f, err := Parse(orders, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Message(f, "Nope"); err == nil || !strings.Contains(err.Error(), "it has: First, Order, Order.Item") {
		t.Errorf("unknown message: %v", err)
	}
	md, _ := Message(f, "Order")
	for _, in := range []string{`{"typo":1}`, `{"totalCents":"x"}`, `{"status":"LOST"}`} {
		if _, err := Encode(md, decodeJSON(t, in)); err == nil {
			t.Errorf("%s was encoded", in)
		}
	}
	for _, data := range []string{"", "\x02", "\x02\x09", "\x01", "\x00\xff"} {
		if v, err := Decode(f, []byte(data)); err == nil {
			t.Errorf("%q was decoded as %v", data, v)
		}
	}
	if _, err := Parse(`syntax = "proto3"; import "x.proto"; message A {}`, nil); err == nil {
		t.Error("a missing import was accepted")
	}
}

// Some serializers register the compiled file instead of its text.
func TestCompiledSchemasAndImports(t *testing.T) {
	const money = `syntax = "proto3"; package acme; message Money { int64 cents = 1; }`
	const bill = `syntax = "proto3"; package acme; import "acme/money.proto"; message Bill { Money total = 1; }`
	imports := map[string]string{"acme/money.proto": money}
	f, err := Parse(bill, imports)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := proto.Marshal(protodesc.ToFileDescriptorProto(f))
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := Parse(base64.StdEncoding.EncodeToString(raw), imports)
	if err != nil {
		t.Fatal(err)
	}
	md, _ := Message(f, "")
	b, err := Encode(md, decodeJSON(t, `{"total":{"cents":5}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Decode(compiled, b); err != nil || !reflect.DeepEqual(got, decodeJSON(t, `{"total":{"cents":5}}`)) {
		t.Errorf("%v %v", got, err)
	}
}
