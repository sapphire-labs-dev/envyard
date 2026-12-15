package contract

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"

	"github.com/sapphire-labs-dev/envyard/internal/avrojson"
)

// LoadAvro loads an .avsc file as a schema for Validate, in the JSON of package avrojson. Fields with a default
// are optional.
func LoadAvro(src Source) (*openapi3.Schema, error) {
	return load(src, "Avro", func(r *reader) (*openapi3.Schema, error) {
		text, err := avroText(r)
		if err != nil {
			return nil, err
		}
		s, err := avrojson.Parse(text)
		if err != nil {
			return nil, err
		}
		return fromAvro(s, map[string]*openapi3.Schema{}), nil
	})
}

// AvroText is an Avro schema with the types it uses from other files inside, which is also what the serializers of
// the services send to a Schema Registry.
func AvroText(src Source) (string, error) { return load(src, "Avro schema", avroText) }

func avroText(r *reader) (string, error) {
	data, err := r.main()
	if err != nil {
		return "", err
	}
	v, err := decodeJSON(data)
	if err != nil {
		return "", err
	}
	in := avroInliner{r: r, known: map[string]bool{}}
	in.define(v, "")
	out, err := in.inline(v, "")
	if err != nil {
		return "", err
	}
	if len(r.files) == 1 {
		return string(data), nil
	}
	var b strings.Builder
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	err = e.Encode(out)
	return strings.TrimSpace(b.String()), err
}

// avroInliner puts the definition of a type where it is first used. Avro has no imports: a schema just uses names.
type avroInliner struct {
	r     *reader
	known map[string]bool // types defined so far, by full name
}

var avroPrimitives = []string{"null", "boolean", "int", "long", "float", "double", "bytes", "string"}

func avroName(name, space string) string {
	if space == "" || strings.Contains(name, ".") {
		return name
	}
	return space + "." + name
}

// spaceOf returns the full name of a definition and the namespace inside it.
func spaceOf(def map[string]any, space string) (full, inner string) {
	if s, ok := def["namespace"].(string); ok {
		space = s
	}
	name, _ := def["name"].(string)
	full = avroName(name, space)
	if i := strings.LastIndex(full, "."); i >= 0 {
		return full, full[:i]
	}
	return full, ""
}

func isDefinition(m map[string]any) bool {
	t, _ := m["type"].(string)
	return slices.Contains([]string{"record", "error", "enum", "fixed"}, t)
}

// define finds the types that a schema defines, anywhere in it.
func (in *avroInliner) define(v any, space string) {
	switch t := v.(type) {
	case []any:
		for _, x := range t {
			in.define(x, space)
		}
	case map[string]any:
		if isDefinition(t) {
			var full string
			full, space = spaceOf(t, space)
			in.known[full] = true
		}
		for _, k := range []string{"type", "items", "values"} {
			in.define(t[k], space)
		}
		if fields, ok := t["fields"].([]any); ok {
			in.define(fields, space)
		}
	}
}

func (in *avroInliner) inline(v any, space string) (any, error) {
	switch t := v.(type) {
	case string:
		full := avroName(t, space)
		if slices.Contains(avroPrimitives, t) || in.known[full] {
			return t, nil
		}
		def, err := in.r.avro(full)
		if err != nil {
			return nil, err
		}
		in.define(def, "")
		def["name"] = full // its namespace is not the one around it
		delete(def, "namespace")
		return in.inline(def, "")
	case []any:
		for i, x := range t {
			var err error
			if t[i], err = in.inline(x, space); err != nil {
				return nil, err
			}
		}
	case map[string]any:
		keys := []string{"type", "items", "values"}
		if isDefinition(t) {
			_, space = spaceOf(t, space)
			keys = nil
			fields, _ := t["fields"].([]any)
			for _, f := range fields {
				if m, ok := f.(map[string]any); ok {
					var err error
					if m["type"], err = in.inline(m["type"], space); err != nil {
						return nil, err
					}
				}
			}
		}
		for _, k := range keys {
			if t[k] == nil || k == "type" && (t[k] == "array" || t[k] == "map") {
				continue
			}
			var err error
			if t[k], err = in.inline(t[k], space); err != nil {
				return nil, err
			}
		}
	}
	return v, nil
}

func typed(types ...string) *openapi3.Schema {
	t := openapi3.Types(types)
	return &openapi3.Schema{Type: &t}
}

// fromAvro converts a schema; named has the records seen so far, which may be recursive.
func fromAvro(s *avrojson.Schema, named map[string]*openapi3.Schema) *openapi3.Schema {
	ref := func(s *avrojson.Schema) *openapi3.SchemaRef { return openapi3.NewSchemaRef("", fromAvro(s, named)) }

	switch s.Type {
	case "record":
		if done, ok := named[s.Name]; ok {
			return done
		}
		out := typed("object")
		out.Properties = openapi3.Schemas{}
		named[s.Name] = out
		for _, f := range s.Fields {
			if !f.HasDefault {
				out.Required = append(out.Required, f.Name)
			}
			out.Properties[f.Name] = ref(f.Type)
		}
		return out
	case "enum":
		out := typed("string")
		for _, sym := range s.Symbols {
			out.Enum = append(out.Enum, sym)
		}
		return out
	case "array":
		out := typed("array")
		out.Items = ref(s.Of)
		return out
	case "map":
		out := typed("object")
		out.AdditionalProperties.Schema = ref(s.Of)
		return out
	case "union":
		isNull := func(b *avrojson.Schema) bool { return b.Type == "null" }
		if i := slices.IndexFunc(s.Branches, isNull); i >= 0 && len(s.Branches) == 2 {
			out := *fromAvro(s.Branches[1-i], named) // a copy: the type itself is not nullable
			out.Nullable = true
			return &out
		}
		out := &openapi3.Schema{}
		for _, b := range s.Branches {
			out.OneOf = append(out.OneOf, ref(b))
		}
		return out
	}

	switch s.Logical {
	case avrojson.Decimal:
		return typed("number")
	case avrojson.Date, avrojson.TimestampMillis, avrojson.TimestampMicros:
		return typed("string", "integer")
	}
	switch s.Type {
	case "null":
		return typed("null")
	case "boolean":
		return typed("boolean")
	case "int", "long":
		return typed("integer")
	case "float", "double":
		return typed("number")
	}
	return typed("string")
}
