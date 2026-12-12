package contract

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"
)

// Mode of validation.
type Mode int

const (
	// Full: the value is what will actually be sent; required fields must be present.
	Full Mode = iota
	// Partial: the value is an expectation; only the fields written are checked.
	Partial
	// Template: like Full, but the wildcard stands for values only known when it is sent.
	Template
)

// Wildcard matches any value in expectations.
const Wildcard = "*"

// Validate checks a JSON value (numbers as json.Number) against a schema and returns readable problems.
// Unknown fields are reported when the schema declares properties (typo detection) and does not allow extras.
func Validate(schema *openapi3.Schema, value any, mode Mode) []string {
	var errs []string
	validate(schema, value, mode, "$", &errs)
	return errs
}

func validate(s *openapi3.Schema, v any, mode Mode, path string, errs *[]string) {
	if s == nil {
		return
	}
	if str, ok := v.(string); ok && str == Wildcard && mode != Full {
		return
	}
	add := func(format string, a ...any) { *errs = append(*errs, path+": "+fmt.Sprintf(format, a...)) }

	if len(s.AllOf) > 0 {
		validate(merge(s), v, mode, path, errs)
		return
	}
	if variants := append(append(openapi3.SchemaRefs{}, s.OneOf...), s.AnyOf...); len(variants) > 0 {
		var first []string
		for i, r := range variants {
			var e []string
			validate(r.Value, v, mode, path, &e)
			if len(e) == 0 {
				return
			}
			if i == 0 {
				first = e
			}
		}
		add("matches none of the oneOf/anyOf variants (first: %s)", strings.Join(first, "; "))
		return
	}

	if v == nil {
		if !s.Nullable && s.Type != nil && !s.Type.Includes("null") {
			add("null is not allowed")
		}
		return
	}

	actual := jsonType(v)
	if s.Type != nil && len(s.Type.Slice()) > 0 && !typeAllowed(s.Type, actual, v) {
		add("expected %s, got %s", strings.Join(s.Type.Slice(), "|"), actual)
		return
	}

	if len(s.Enum) > 0 && !inEnum(s.Enum, v) {
		add("value %s is not one of %s", show(v), showEnum(s.Enum))
	}

	switch val := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if prop, ok := s.Properties[k]; ok && prop != nil {
				validate(prop.Value, val[k], mode, path+"."+k, errs)
				continue
			}
			if ap := s.AdditionalProperties.Schema; ap != nil {
				validate(ap.Value, val[k], mode, path+"."+k, errs)
				continue
			}
			allowed := s.AdditionalProperties.Has != nil && *s.AdditionalProperties.Has
			if len(s.Properties) > 0 && !allowed {
				add("unknown field '%s' (contract has: %s)", k, strings.Join(propNames(s), ", "))
			}
		}
		if mode != Partial {
			for _, r := range s.Required {
				if _, ok := val[r]; !ok {
					add("missing required field '%s'", r)
				}
			}
		}
	case []any:
		if s.Items != nil {
			for i, item := range val {
				validate(s.Items.Value, item, mode, fmt.Sprintf("%s[%d]", path, i), errs)
			}
		}
	}
}

// merge flattens allOf into one object schema (properties and required are unioned).
func merge(s *openapi3.Schema) *openapi3.Schema {
	out := *s
	out.AllOf = nil
	out.Properties = openapi3.Schemas{}
	for k, v := range s.Properties {
		out.Properties[k] = v
	}
	out.Required = append([]string{}, s.Required...)
	for _, r := range s.AllOf {
		if r == nil || r.Value == nil {
			continue
		}
		part := r.Value
		if len(part.AllOf) > 0 {
			part = merge(part)
		}
		for k, v := range part.Properties {
			out.Properties[k] = v
		}
		out.Required = append(out.Required, part.Required...)
		if out.Type == nil {
			out.Type = part.Type
		}
		if part.AdditionalProperties.Has != nil || part.AdditionalProperties.Schema != nil {
			out.AdditionalProperties = part.AdditionalProperties
		}
	}
	return &out
}

func jsonType(v any) string {
	switch t := v.(type) {
	case map[string]any:
		return "object"
	case []any:
		return "array"
	case string:
		return "string"
	case bool:
		return "boolean"
	case json.Number:
		if isInteger(t) {
			return "integer"
		}
		return "number"
	case float64, int:
		return "number"
	}
	return fmt.Sprintf("%T", v)
}

func isInteger(n json.Number) bool {
	if _, err := n.Int64(); err == nil {
		return true
	}
	f, err := n.Float64()
	return err == nil && f == float64(int64(f))
}

func typeAllowed(types *openapi3.Types, actual string, v any) bool {
	for _, t := range types.Slice() {
		switch {
		case t == actual:
			return true
		case t == "number" && actual == "integer":
			return true
		}
	}
	return false
}

func inEnum(enum []any, v any) bool {
	for _, e := range enum {
		if equalJSON(e, v) {
			return true
		}
	}
	return false
}

// equalJSON compares scalars across representations (json.Number vs float64 etc.).
func equalJSON(a, b any) bool {
	na, aNum := toFloat(a)
	nb, bNum := toFloat(b)
	if aNum && bNum {
		return na == nb
	}
	return fmt.Sprint(a) == fmt.Sprint(b)
}

func toFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case json.Number:
		f, err := t.Float64()
		return f, err == nil
	case float64:
		return t, true
	case int:
		return float64(t), true
	}
	return 0, false
}

func propNames(s *openapi3.Schema) []string {
	names := make([]string, 0, len(s.Properties))
	for k := range s.Properties {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

func show(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func showEnum(e []any) string {
	parts := make([]string, len(e))
	for i, x := range e {
		parts[i] = show(x)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}
