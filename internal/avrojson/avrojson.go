// Package avrojson converts Avro messages to the JSON people write in scenarios, and back. Unions have no type
// wrapper ("a", not {"string": "a"}), decimals are numbers, timestamps are RFC 3339 and dates YYYY-MM-DD.
package avrojson

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/twmb/avro"

	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

// BinaryPrefix marks bytes that are not text.
const BinaryPrefix = "base64:"

// Logical types with their own JSON. The others are shown as the type they are written with.
const (
	Decimal         = "decimal"
	Date            = "date"
	TimestampMillis = "timestamp-millis"
	TimestampMicros = "timestamp-micros"
)

// Schema is a parsed schema, or a type inside it. Names are resolved, so a recursive type points to itself.
type Schema struct {
	Type     string // record, enum, array, map, union, fixed or a primitive
	Logical  string // logical type, if any
	Name     string // full name of a record, enum or fixed
	Fields   []Field
	Of       *Schema // items of an array, values of a map
	Branches []*Schema
	Symbols  []string
	Size     int // of a fixed
	Scale    int // of a decimal

	codec *avro.Schema // only in what Parse returns
}

// Field is a field of a record.
type Field struct {
	Name       string
	Type       *Schema
	HasDefault bool
}

// Parse reads a schema. References are the schemas it uses by name, in order of dependency.
func Parse(schema string, references ...string) (*Schema, error) {
	var cache avro.SchemaCache
	b := builder{}
	for i, r := range references {
		if slices.Contains(references[:i], r) {
			continue
		}
		s, err := cache.Parse(r, options...)
		if err != nil {
			return nil, err
		}
		b.build(s.Root(), "")
	}
	s, err := cache.Parse(schema, options...)
	if err != nil {
		return nil, err
	}
	out := *b.build(s.Root(), "")
	out.codec = s
	return &out, nil
}

// options make the library return numbers and bytes as the JSON of this package.
var options = []avro.SchemaOpt{
	avro.WithLaxNames(avro.JavaNaming),
	avro.CustomType{AvroType: "int", Decode: func(v any, n *avro.SchemaNode) (any, error) {
		return intOut(logicalOf(n), int64(v.(int32))), nil
	}},
	avro.CustomType{AvroType: "long", Decode: func(v any, n *avro.SchemaNode) (any, error) {
		return intOut(logicalOf(n), v.(int64)), nil
	}},
	avro.CustomType{AvroType: "float", Decode: func(v any, _ *avro.SchemaNode) (any, error) {
		return floatOut(float64(v.(float32)), 32), nil
	}},
	avro.CustomType{AvroType: "double", Decode: func(v any, _ *avro.SchemaNode) (any, error) {
		return floatOut(v.(float64), 64), nil
	}},
	avro.CustomType{AvroType: "bytes", Decode: decodeBytes},
	avro.CustomType{AvroType: "fixed", Decode: decodeBytes},
}

func decodeBytes(v any, n *avro.SchemaNode) (any, error) {
	return bytesOut(logicalOf(n), n.Scale, v.([]byte)), nil
}

// logicalOf ignores a logicalType written on a field instead of on its type, as the Java serializers do.
func logicalOf(n *avro.SchemaNode) string {
	if n.Props["logicalType"] == nil || !n.OkLogicalType() {
		return ""
	}
	return n.LogicalType
}

// builder has the named types seen so far.
type builder map[string]*Schema

func (b builder) build(n *avro.SchemaNode, space string) *Schema {
	s := &Schema{Type: n.Type, Logical: logicalOf(n), Symbols: n.Symbols, Size: n.Size, Scale: n.Scale}
	switch n.Type {
	case "null", "boolean", "int", "long", "float", "double", "string", "bytes":
	case "array":
		s.Of = b.build(n.Items, space)
	case "map":
		s.Of = b.build(n.Values, space)
	case "union":
		for i := range n.Branches {
			s.Branches = append(s.Branches, b.build(&n.Branches[i], space))
		}
	case "record", "error", "enum", "fixed":
		s.Name, space = n.Name, n.Namespace
		if i := strings.LastIndex(n.Name, "."); i >= 0 {
			space = n.Name[:i]
		} else if space != "" {
			s.Name = space + "." + n.Name
		}
		b[s.Name] = s // before its fields, which may use it
		if n.Type == "error" {
			s.Type = "record"
		}
		for i := range n.Fields {
			f := &n.Fields[i]
			s.Fields = append(s.Fields, Field{f.Name, b.build(&f.Type, space), f.HasDefault})
		}
	default: // a name; the library checked that it exists
		if known := b[space+"."+n.Type]; known != nil && !strings.Contains(n.Type, ".") {
			return known
		}
		return b[n.Type]
	}
	return s
}

// Decode turns an Avro value into JSON (numbers as json.Number).
func Decode(s *Schema, data []byte) (any, error) {
	var v any
	_, err := s.codec.Decode(data, &v)
	return v, err
}

// Encode turns JSON (numbers as json.Number) into an Avro value. Missing fields take their default.
func Encode(s *Schema, v any) ([]byte, error) {
	native, err := toAvro(s, v, "$")
	if err != nil {
		return nil, err
	}
	return s.codec.Encode(native)
}

func intOut(logical string, n int64) any {
	switch logical {
	case Date:
		return time.Unix(n*86400, 0).UTC().Format(time.DateOnly)
	case TimestampMillis:
		return time.UnixMilli(n).UTC().Format(time.RFC3339Nano)
	case TimestampMicros:
		return time.UnixMicro(n).UTC().Format(time.RFC3339Nano)
	}
	return json.Number(fmt.Sprint(n))
}

func floatOut(f float64, bits int) any {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return fmt.Sprint(f) // JSON has no such numbers
	}
	if bits == 32 {
		return json.Number(fmt.Sprint(float32(f)))
	}
	return json.Number(fmt.Sprint(f))
}

func bytesOut(logical string, scale int, b []byte) any {
	if logical == Decimal {
		n := new(big.Int).SetBytes(b)
		if len(b) > 0 && b[0]&0x80 != 0 { // two's complement
			n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(len(b)*8)))
		}
		den := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
		return json.Number(new(big.Rat).SetFrac(n, den).FloatString(scale))
	}
	if utf8.Valid(b) && !strings.HasPrefix(string(b), BinaryPrefix) {
		return string(b)
	}
	return BinaryPrefix + base64.StdEncoding.EncodeToString(b)
}

// toAvro checks a value and returns what the library takes for it.
func toAvro(s *Schema, v any, path string) (any, error) {
	switch s.Type {
	case "record":
		return recordToAvro(s, v, path)
	case "array":
		return arrayToAvro(s, v, path)
	case "map":
		return mapToAvro(s, v, path)
	case "union":
		return unionToAvro(s, v, path)
	case "bytes":
		b, err := bytesIn(s, v)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		return b, nil
	}
	out, want := scalarToAvro(s, v)
	if want != "" {
		return nil, mismatch(path, want, v)
	}
	return out, nil
}

func mismatch(path, want string, v any) error {
	return fmt.Errorf("%s: expected %s, got %s", path, want, jsonmatch.Text(v))
}

func recordToAvro(s *Schema, v any, path string) (any, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, mismatch(path, "an object", v)
	}
	out := map[string]any{}
	for _, f := range s.Fields {
		fv, ok := m[f.Name]
		if !ok {
			if !f.HasDefault {
				return nil, fmt.Errorf("%s: missing field '%s'", path, f.Name)
			}
			continue // the library writes the default
		}
		var err error
		if out[f.Name], err = toAvro(f.Type, fv, path+"."+f.Name); err != nil {
			return nil, err
		}
	}
	for k := range m {
		if !slices.ContainsFunc(s.Fields, func(f Field) bool { return f.Name == k }) {
			return nil, fmt.Errorf("%s: unknown field '%s'", path, k)
		}
	}
	return out, nil
}

func arrayToAvro(s *Schema, v any, path string) (any, error) {
	list, ok := v.([]any)
	if !ok {
		return nil, mismatch(path, "an array", v)
	}
	out := make([]any, len(list))
	for i, e := range list {
		var err error
		if out[i], err = toAvro(s.Of, e, fmt.Sprintf("%s[%d]", path, i)); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func mapToAvro(s *Schema, v any, path string) (any, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, mismatch(path, "an object", v)
	}
	out := make(map[string]any, len(m))
	for k, e := range m {
		var err error
		if out[k], err = toAvro(s.Of, e, path+"."+k); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// unionToAvro uses the first branch that takes the value.
func unionToAvro(s *Schema, v any, path string) (any, error) {
	var last error
	for _, b := range s.Branches {
		out, err := toAvro(b, v, path)
		switch {
		case err == nil && b.Type == "null":
			return nil, nil
		case err == nil && b.Name != "":
			return map[string]any{b.Name: out}, nil
		case err == nil:
			return map[string]any{b.Type: out}, nil
		case b.Type != "null":
			last = err
		}
	}
	return nil, fmt.Errorf("%s: no type of the union takes %s (%v)", path, jsonmatch.Text(v), last)
}

// scalarToAvro converts a value of a type without parts. want says what was expected when it does not match.
func scalarToAvro(s *Schema, v any) (out any, want string) {
	switch s.Type {
	case "enum":
		if sym, ok := v.(string); ok && slices.Contains(s.Symbols, sym) {
			return sym, ""
		}
		return nil, "one of " + strings.Join(s.Symbols, ", ")
	case "fixed":
		if b, err := bytesIn(s, v); err == nil && len(b) == s.Size {
			return b, ""
		}
		return nil, fmt.Sprintf("%d bytes", s.Size)
	case "null":
		if v == nil {
			return nil, ""
		}
		return nil, "null"
	case "boolean":
		if _, ok := v.(bool); ok {
			return v, ""
		}
		return nil, "true or false"
	case "int", "long":
		if n, ok := intIn(s, v); ok && (s.Type == "long" || int64(int32(n)) == n) {
			return n, ""
		}
		return nil, describe(s)
	case "float", "double":
		if n, ok := v.(json.Number); ok {
			if f, err := n.Float64(); err == nil {
				return f, ""
			}
		}
		return nil, "a number"
	case "string":
		if _, ok := v.(string); ok {
			return v, ""
		}
		return nil, "a string"
	}
	return nil, "a supported type, not " + s.Type
}

func describe(s *Schema) string {
	switch s.Logical {
	case Date:
		return "a date (YYYY-MM-DD)"
	case TimestampMillis, TimestampMicros:
		return "a timestamp (RFC 3339)"
	}
	return "an integer (" + s.Type + ")"
}

func intIn(s *Schema, v any) (int64, bool) {
	if n, ok := v.(json.Number); ok {
		i, err := n.Int64()
		return i, err == nil
	}
	str, ok := v.(string)
	if !ok {
		return 0, false
	}
	switch s.Logical {
	case Date:
		t, err := time.Parse(time.DateOnly, str)
		return t.Unix() / 86400, err == nil
	case TimestampMillis:
		t, err := time.Parse(time.RFC3339Nano, str)
		return t.UnixMilli(), err == nil
	case TimestampMicros:
		t, err := time.Parse(time.RFC3339Nano, str)
		return t.UnixMicro(), err == nil
	}
	return 0, false
}

func bytesIn(s *Schema, v any) ([]byte, error) {
	if s.Logical != Decimal {
		str, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("expected a string, got %s", jsonmatch.Text(v))
		}
		if enc, ok := strings.CutPrefix(str, BinaryPrefix); ok {
			return base64.StdEncoding.DecodeString(enc)
		}
		return []byte(str), nil
	}
	num, ok := v.(json.Number)
	r, valid := new(big.Rat).SetString(string(num))
	if !ok || !valid {
		return nil, fmt.Errorf("expected a number, got %s", jsonmatch.Text(v))
	}
	r.Mul(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(s.Scale)), nil)))
	if !r.IsInt() {
		return nil, fmt.Errorf("%s has more than %d decimal places", num, s.Scale)
	}
	n := r.Num()
	length := max(s.Size, n.BitLen()/8+1) // with room for the sign
	if n.Sign() < 0 {
		n = new(big.Int).Add(n, new(big.Int).Lsh(big.NewInt(1), uint(length*8)))
	}
	return n.FillBytes(make([]byte, length)), nil
}
