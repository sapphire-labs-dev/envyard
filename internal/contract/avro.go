package contract

import (
	"fmt"
	"os"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/hamba/avro/v2"

	"github.com/sapphire-labs-dev/envyard/internal/avrojson"
)

// LoadAvro loads an .avsc file as a schema for Validate, in the JSON of package avrojson. Fields with a default
// are optional.
func LoadAvro(path string) (*openapi3.Schema, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	s, err := avrojson.Parse(string(data))
	if err != nil {
		return nil, fmt.Errorf("cannot parse Avro %s: %v", path, err)
	}
	return fromAvro(s, map[string]*openapi3.Schema{}), nil
}

// fromAvro converts a schema; named has the records seen so far, which may be recursive.
func fromAvro(s avro.Schema, named map[string]*openapi3.Schema) *openapi3.Schema {
	typed := func(types ...string) *openapi3.Schema {
		t := openapi3.Types(types)
		return &openapi3.Schema{Type: &t}
	}
	ref := func(s avro.Schema) *openapi3.SchemaRef { return openapi3.NewSchemaRef("", fromAvro(s, named)) }

	switch t := s.(type) {
	case *avro.RefSchema:
		return fromAvro(t.Schema(), named)
	case *avro.RecordSchema:
		if done, ok := named[t.FullName()]; ok {
			return done
		}
		out := typed("object")
		out.Properties = openapi3.Schemas{}
		named[t.FullName()] = out
		for _, f := range t.Fields() {
			if !f.HasDefault() {
				out.Required = append(out.Required, f.Name())
			}
		}
		for _, f := range t.Fields() {
			out.Properties[f.Name()] = ref(f.Type())
		}
		return out
	case *avro.EnumSchema:
		out := typed("string")
		for _, sym := range t.Symbols() {
			out.Enum = append(out.Enum, sym)
		}
		return out
	case *avro.ArraySchema:
		out := typed("array")
		out.Items = ref(t.Items())
		return out
	case *avro.MapSchema:
		out := typed("object")
		out.AdditionalProperties.Schema = ref(t.Values())
		return out
	case *avro.UnionSchema:
		if types := t.Types(); t.Nullable() && len(types) == 2 {
			_, i := t.Indices()
			out := *fromAvro(types[i], named) // a copy: the type itself is not nullable
			out.Nullable = true
			return &out
		}
		out := &openapi3.Schema{}
		for _, b := range t.Types() {
			out.OneOf = append(out.OneOf, ref(b))
		}
		return out
	}

	switch logical := avrojson.Logical(s); {
	case logical == avro.Decimal:
		return typed("number")
	case logical == avro.Date, logical == avro.TimestampMillis, logical == avro.TimestampMicros:
		return typed("string", "integer")
	}
	switch s.Type() {
	case avro.Null:
		return typed("null")
	case avro.Boolean:
		return typed("boolean")
	case avro.Int, avro.Long:
		return typed("integer")
	case avro.Float, avro.Double:
		return typed("number")
	}
	return typed("string")
}
