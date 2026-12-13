package contract

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"

	"github.com/sapphire-labs-dev/envyard/internal/avrojson"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

func writeAll(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, text := range files {
		f := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// outside is a service whose contracts are all in files, by id; asked are the ids that were fetched.
func outside(t *testing.T, files map[string]string) (s *model.LoadedService, asked *[]string) {
	dir := t.TempDir()
	writeAll(t, dir, files)
	asked = &[]string{}
	return &model.LoadedService{Name: "svc", Dir: t.TempDir(), Fetch: func(id string) (string, error) {
		if !slices.Contains(*asked, id) {
			*asked = append(*asked, id)
		}
		if _, ok := files[id]; !ok {
			return "", fmt.Errorf("no %s", id)
		}
		return filepath.Join(dir, filepath.FromSlash(id)), nil
	}}, asked
}

var contracts = map[string]string{
	"proto/acme/orders/order.proto": `syntax = "proto3"; package acme.orders;
		// import "commented.proto";
		import "acme/common/money.proto"; import "google/protobuf/timestamp.proto"; import "acme/common/ids.proto";
		message Order { acme.common.Money total = 1; google.protobuf.Timestamp at = 2; acme.common.Id id = 3; }`,
	"proto/acme/common/money.proto": `syntax = "proto3"; package acme.common; import "acme/common/ids.proto"; message Money { int64 cents = 1; Id id = 2; }`,
	"proto/acme/common/ids.proto":   `syntax = "proto3"; package acme.common; message Id { string value = 1; }`,

	"avro/order.avsc": `{"type": "record", "name": "Order", "namespace": "acme.orders", "fields": [
		{"name": "total", "type": "acme.common.Money"},
		{"name": "others", "type": {"type": "array", "items": "acme.common.Money"}, "default": []},
		{"name": "kind", "type": ["null", "Kind"], "default": null},
		{"name": "parent", "type": ["null", "Order"], "default": null}]}`,
	"avro/kind.avsc":         `{"type": "enum", "name": "Kind", "namespace": "acme.orders", "symbols": ["A", "B"]}`,
	"avro/common/types.avsc": `{"type": "record", "name": "Money", "namespace": "acme.common", "fields": [{"name": "cents", "type": "long"}, {"name": "currency", "type": "Currency"}]}`,
	"avro/common/cur.avsc":   `{"type": "enum", "name": "acme.common.Currency", "symbols": ["BRL", "USD"]}`,

	"api/orders/openapi.yaml": `
openapi: 3.0.3
info: { title: t, version: "1" }
paths:
  /orders:
    get:
      responses:
        "200":
          description: ok
          content: { application/json: { schema: { $ref: "../common/order.yaml#/components/schemas/Order" } } }`,
	"api/common/order.yaml": `
components:
  schemas:
    Order: { type: object, required: [total], properties: { total: { $ref: "money.yaml" } } }`,
	"api/common/money.yaml": `{ type: object, properties: { cents: { type: integer } } }`,
	"api/events.yaml": `
asyncapi: 2.6.0
channels:
  order-created:
    publish: { message: { payload: { $ref: "common/order.yaml#/components/schemas/Order" } } }`,
	"unrelated.proto": `broken`,
	"avro/bad.avsc":   `broken`,
}

// ids moves the contracts to where a company with a central registry would have them.
func ids() map[string]string {
	out := map[string]string{}
	for name, text := range contracts {
		switch {
		case name == "avro/kind.avsc":
			name = "acme.orders.Kind"
		case name == "avro/common/types.avsc":
			name = "acme.common.Money"
		case name == "avro/common/cur.avsc":
			name = "acme.common.Currency"
		}
		out[strings.TrimPrefix(name, "proto/")] = text
	}
	return out
}

func TestContractsWithImports(t *testing.T) {
	inside := &model.LoadedService{Name: "svc", Dir: t.TempDir()}
	writeAll(t, inside.Dir, contracts)
	central, asked := outside(t, ids())

	for where, of := range map[string]func(string) Source{
		"in the service": func(f string) Source { return Of(inside, f) },
		"fetched":        func(f string) Source { return Of(central, "contract:"+strings.TrimPrefix(f, "proto/")) },
	} {
		invalid := map[string]any{"total": map[string]any{"cents": "x"}}
		check := func(kind string, s *openapi3.Schema, err error) {
			t.Helper()
			if err != nil {
				t.Errorf("%s, %s: %v", kind, where, err)
			} else if errs := Validate(s, invalid, Partial); len(errs) != 1 || !strings.Contains(errs[0], "cents") {
				t.Errorf("%s, %s: the imported type is not checked: %v", kind, where, errs)
			}
		}
		s, err := LoadProto(of("proto/acme/orders/order.proto"), "Order")
		check("proto", s, err)
		files, err := ProtoFiles(of("proto/acme/orders/order.proto"))
		var names []string
		for _, f := range files {
			names = append(names, f.Name)
		}
		if err != nil || len(names) != 3 || names[0] != "acme/common/ids.proto" || names[1] != "acme/common/money.proto" ||
			!slices.Equal(files[2].Imports, []string{"acme/common/money.proto", "acme/common/ids.proto"}) {
			t.Errorf("%s: files %v, %v", where, names, err)
		}

		s, err = LoadAvro(of("avro/order.avsc"))
		check("avro", s, err)
		text, err := AvroText(of("avro/order.avsc"))
		if err != nil || strings.Count(text, `"symbols":["BRL","USD"]`) != 1 {
			t.Errorf("%s: %s, %v", where, text, err)
		}
		if _, err := avrojson.Parse(text); err != nil {
			t.Errorf("%s: the schema is not complete: %v", where, err)
		}

		doc, err := LoadOpenAPI(of("api/orders/openapi.yaml"))
		if err != nil {
			t.Fatalf("%s: %v", where, err)
		}
		op, err := FindOperation(doc, "GET", "/orders")
		if err != nil {
			t.Fatal(err)
		}
		s, _ = op.ResponseSchema(200)
		check("openapi", s, nil)
		text, err = OpenAPIText(of("api/orders/openapi.yaml"))
		if err != nil || strings.Contains(text, ".yaml") || !strings.Contains(text, "cents") {
			t.Errorf("%s: the mock does not get a complete document: %s, %v", where, text, err)
		}

		events, err := LoadAsyncAPI(of("api/events.yaml"))
		if err != nil {
			t.Fatalf("%s: %v", where, err)
		}
		check("asyncapi", events.Payloads["order-created"][0], nil)
	}
	slices.Sort(*asked)
	want := []string{"acme.common.Currency", "acme.common.Money", "acme.orders.Kind", "acme/common/ids.proto", "acme/common/money.proto",
		"acme/orders/order.proto", "api/common/money.yaml", "api/common/order.yaml", "api/events.yaml", "api/orders/openapi.yaml", "avro/order.avsc"}
	if !slices.Equal(*asked, want) {
		t.Errorf("fetched %q", *asked)
	}
}

// What a service does not have may still come from outside: shared types are often only there.
func TestServiceWithSharedTypesOutside(t *testing.T) {
	s, asked := outside(t, map[string]string{"shared/ids.proto": `syntax = "proto3"; package shared; message Id { string v = 1; }`})
	writeAll(t, s.Dir, map[string]string{"a.proto": `syntax = "proto3"; import "shared/ids.proto"; message A { shared.Id id = 1; }`})
	if _, err := LoadProto(Of(s, "a.proto"), ""); err != nil || len(*asked) != 1 {
		t.Errorf("%v, fetched %v", err, *asked)
	}
}

func TestChangedImportsAreReadAgain(t *testing.T) {
	s := &model.LoadedService{Name: "svc", Dir: t.TempDir()}
	writeAll(t, s.Dir, map[string]string{"a.yaml": "asyncapi: 2.0.0\nchannels: { t: { publish: { message: { payload: { $ref: b.yaml } } } } }", "b.yaml": "type: object"})
	get := func() string {
		d, err := LoadAsyncAPI(Of(s, "a.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		return d.Payloads["t"][0].Type.Slice()[0]
	}
	if got := get(); got != "object" {
		t.Fatal(got)
	}
	writeAll(t, s.Dir, map[string]string{"b.yaml": "type: string"})
	_ = os.Chtimes(filepath.Join(s.Dir, "b.yaml"), time.Now(), time.Now().Add(time.Hour))
	if got := get(); got != "string" {
		t.Errorf("the old import is still used: %s", got)
	}
}

func TestBrokenImports(t *testing.T) {
	s := &model.LoadedService{Name: "svc", Dir: t.TempDir()}
	openapi := "openapi: 3.0.0\ninfo: { title: t, version: '1' }\npaths: { /a: { $ref: '%s' } }"
	writeAll(t, s.Dir, map[string]string{
		"missing.proto": `syntax = "proto3"; import "x/y.proto"; message A {}`,
		"up.proto":      `syntax = "proto3"; import "../y.proto"; message A {}`,
		"loop.proto":    `syntax = "proto3"; import "loop2.proto"; message A {}`,
		"loop2.proto":   `syntax = "proto3"; import "loop3.proto"; message B {}`,
		"loop3.proto":   `syntax = "proto3"; import "loop2.proto"; message C {}`,
		"missing.avsc":  `{"type": "record", "name": "A", "fields": [{"name": "x", "type": "acme.X"}]}`,
		"web.yaml":      fmt.Sprintf(openapi, "https://example.com/a.yaml"),
		"away.yaml":     "asyncapi: 2.0.0\nchannels: { t: { $ref: '../../a.yaml' } }",
	})
	for file, want := range map[string]string{
		"missing.proto": `"x/y.proto" is not in the service`, "up.proto": "invalid import", "loop.proto": "import each other",
		"missing.avsc": "type acme.X is not in the schema", "web.yaml": "only files are supported", "away.yaml": "outside of the service",
	} {
		var err error
		switch filepath.Ext(file) {
		case ".proto":
			_, err = LoadProto(Of(s, file), "")
		case ".avsc":
			_, err = LoadAvro(Of(s, file))
		default:
			if _, err = LoadOpenAPI(Of(s, file)); file == "away.yaml" {
				_, err = LoadAsyncAPI(Of(s, file))
			}
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", file, err)
		}
	}
}
