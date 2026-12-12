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

	"github.com/hamba/avro/v2"

	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

// BinaryPrefix marks bytes that are not text.
const BinaryPrefix = "base64:"

// Parse reads a schema. References are the schemas it uses by name, in order of dependency.
func Parse(schema string, references ...string) (avro.Schema, error) {
	cache := &avro.SchemaCache{} // not the library's global one: versions of a schema share its name
	for _, r := range references {
		if _, err := avro.ParseWithCache(r, "", cache); err != nil {
			return nil, err
		}
	}
	return avro.ParseWithCache(schema, "", cache)
}

// Decode turns an Avro value into JSON (numbers as json.Number).
func Decode(s avro.Schema, data []byte) (any, error) {
	r := avro.NewReader(nil, 0)
	r.Reset(data)
	v := read(r, s)
	if r.Error != nil {
		return nil, r.Error
	}
	return v, nil
}

// Encode turns JSON (numbers as json.Number) into an Avro value. Missing fields take their default.
func Encode(s avro.Schema, v any) ([]byte, error) {
	var buf strings.Builder
	w := avro.NewWriter(&buf, 512)
	if err := write(w, s, v, "$"); err != nil {
		return nil, err
	}
	if err := w.Flush(); err != nil {
		return nil, err
	}
	return []byte(buf.String()), nil
}

// Logical returns the logical type of a schema, if any.
func Logical(s avro.Schema) avro.LogicalType {
	if l, ok := s.(avro.LogicalTypeSchema); ok && l.Logical() != nil {
		return l.Logical().Type()
	}
	return ""
}

func scaleOf(s avro.Schema) int {
	return s.(avro.LogicalTypeSchema).Logical().(*avro.DecimalLogicalSchema).Scale()
}

func read(r *avro.Reader, s avro.Schema) any {
	if r.Error != nil {
		return nil
	}
	switch t := s.(type) {
	case *avro.RefSchema:
		return read(r, t.Schema())
	case *avro.RecordSchema:
		out := map[string]any{}
		for _, f := range t.Fields() {
			out[f.Name()] = read(r, f.Type())
		}
		return out
	case *avro.EnumSchema:
		sym, ok := t.Symbol(int(r.ReadInt()))
		if !ok {
			r.ReportError("enum", "unknown symbol")
		}
		return sym
	case *avro.ArraySchema:
		out := []any{}
		r.ReadArrayCB(func(r *avro.Reader) bool {
			out = append(out, read(r, t.Items()))
			return r.Error == nil
		})
		return out
	case *avro.MapSchema:
		out := map[string]any{}
		r.ReadMapCB(func(r *avro.Reader, key string) bool {
			out[key] = read(r, t.Values())
			return r.Error == nil
		})
		return out
	case *avro.UnionSchema:
		i := r.ReadLong()
		if i < 0 || int(i) >= len(t.Types()) {
			r.ReportError("union", "unknown branch")
			return nil
		}
		return read(r, t.Types()[i])
	case *avro.FixedSchema:
		b := make([]byte, t.Size())
		r.Read(b)
		return bytesOut(s, b)
	}
	switch s.Type() {
	case avro.Null:
		return nil
	case avro.Boolean:
		return r.ReadBool()
	case avro.Int:
		return intOut(s, int64(r.ReadInt()))
	case avro.Long:
		return intOut(s, r.ReadLong())
	case avro.Float:
		return floatOut(float64(r.ReadFloat()), 32)
	case avro.Double:
		return floatOut(r.ReadDouble(), 64)
	case avro.String:
		return r.ReadString()
	case avro.Bytes:
		return bytesOut(s, r.ReadBytes())
	}
	r.ReportError("read", "unsupported type "+string(s.Type()))
	return nil
}

func intOut(s avro.Schema, n int64) any {
	switch Logical(s) {
	case avro.Date:
		return time.Unix(n*86400, 0).UTC().Format(time.DateOnly)
	case avro.TimestampMillis:
		return time.UnixMilli(n).UTC().Format(time.RFC3339Nano)
	case avro.TimestampMicros:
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

func bytesOut(s avro.Schema, b []byte) any {
	if Logical(s) == avro.Decimal {
		n := new(big.Int).SetBytes(b)
		if len(b) > 0 && b[0]&0x80 != 0 { // two's complement
			n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(len(b)*8)))
		}
		scale := scaleOf(s)
		den := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
		return json.Number(new(big.Rat).SetFrac(n, den).FloatString(scale))
	}
	if utf8.Valid(b) && !strings.HasPrefix(string(b), BinaryPrefix) {
		return string(b)
	}
	return BinaryPrefix + base64.StdEncoding.EncodeToString(b)
}

func write(w *avro.Writer, s avro.Schema, v any, path string) error {
	bad := func(want string) error { return fmt.Errorf("%s: expected %s, got %s", path, want, jsonmatch.Text(v)) }
	switch t := s.(type) {
	case *avro.RefSchema:
		return write(w, t.Schema(), v, path)
	case *avro.RecordSchema:
		m, ok := v.(map[string]any)
		if !ok {
			return bad("an object")
		}
		known := map[string]bool{}
		for _, f := range t.Fields() {
			known[f.Name()] = true
			fv, ok := m[f.Name()]
			if !ok {
				if !f.HasDefault() {
					return fmt.Errorf("%s: missing field '%s'", path, f.Name())
				}
				b, err := json.Marshal(f.Default())
				if err != nil {
					return err
				}
				if fv, err = jsonmatch.Decode(string(b)); err != nil {
					return err
				}
			}
			if err := write(w, f.Type(), fv, path+"."+f.Name()); err != nil {
				return err
			}
		}
		for k := range m {
			if !known[k] {
				return fmt.Errorf("%s: unknown field '%s'", path, k)
			}
		}
		return nil
	case *avro.EnumSchema:
		sym, _ := v.(string)
		i := slices.Index(t.Symbols(), sym)
		if i < 0 {
			return bad("one of " + strings.Join(t.Symbols(), ", "))
		}
		w.WriteInt(int32(i))
		return nil
	case *avro.ArraySchema:
		list, ok := v.([]any)
		if !ok {
			return bad("an array")
		}
		if len(list) > 0 {
			w.WriteLong(int64(len(list)))
			for i, e := range list {
				if err := write(w, t.Items(), e, fmt.Sprintf("%s[%d]", path, i)); err != nil {
					return err
				}
			}
		}
		w.WriteLong(0)
		return nil
	case *avro.MapSchema:
		m, ok := v.(map[string]any)
		if !ok {
			return bad("an object")
		}
		if len(m) > 0 {
			w.WriteLong(int64(len(m)))
			for k, e := range m {
				w.WriteString(k)
				if err := write(w, t.Values(), e, path+"."+k); err != nil {
					return err
				}
			}
		}
		w.WriteLong(0)
		return nil
	case *avro.UnionSchema:
		var last error
		for i, b := range t.Types() { // the first branch that takes the value
			if _, err := Encode(b, v); err != nil {
				if b.Type() != avro.Null {
					last = err
				}
				continue
			}
			w.WriteLong(int64(i))
			return write(w, b, v, path)
		}
		return fmt.Errorf("%s: no type of the union takes %s (%v)", path, jsonmatch.Text(v), last)
	case *avro.FixedSchema:
		b, err := bytesIn(s, v, t.Size())
		if err != nil || len(b) != t.Size() {
			return bad(fmt.Sprintf("%d bytes", t.Size()))
		}
		_, _ = w.Write(b)
		return nil
	}
	switch s.Type() {
	case avro.Null:
		if v != nil {
			return bad("null")
		}
	case avro.Boolean:
		b, ok := v.(bool)
		if !ok {
			return bad("true or false")
		}
		w.WriteBool(b)
	case avro.Int, avro.Long:
		n, ok := intIn(s, v)
		if !ok || (s.Type() == avro.Int && int64(int32(n)) != n) {
			return bad(describe(s))
		}
		w.WriteLong(n) // the same encoding as int
	case avro.Float, avro.Double:
		n, ok := v.(json.Number)
		f, err := n.Float64()
		if !ok || err != nil {
			return bad("a number")
		}
		if s.Type() == avro.Float {
			w.WriteFloat(float32(f))
		} else {
			w.WriteDouble(f)
		}
	case avro.String:
		str, ok := v.(string)
		if !ok {
			return bad("a string")
		}
		w.WriteString(str)
	case avro.Bytes:
		b, err := bytesIn(s, v, 0)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		w.WriteBytes(b)
	default:
		return bad("a supported type, not " + string(s.Type()))
	}
	return nil
}

func describe(s avro.Schema) string {
	switch Logical(s) {
	case avro.Date:
		return "a date (YYYY-MM-DD)"
	case avro.TimestampMillis, avro.TimestampMicros:
		return "a timestamp (RFC 3339)"
	}
	return "an integer (" + string(s.Type()) + ")"
}

func intIn(s avro.Schema, v any) (int64, bool) {
	if n, ok := v.(json.Number); ok {
		i, err := n.Int64()
		return i, err == nil
	}
	str, ok := v.(string)
	if !ok {
		return 0, false
	}
	switch Logical(s) {
	case avro.Date:
		t, err := time.Parse(time.DateOnly, str)
		return t.Unix() / 86400, err == nil
	case avro.TimestampMillis:
		t, err := time.Parse(time.RFC3339Nano, str)
		return t.UnixMilli(), err == nil
	case avro.TimestampMicros:
		t, err := time.Parse(time.RFC3339Nano, str)
		return t.UnixMicro(), err == nil
	}
	return 0, false
}

// bytesIn encodes bytes; size is that of a fixed, or 0.
func bytesIn(s avro.Schema, v any, size int) ([]byte, error) {
	if Logical(s) != avro.Decimal {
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
	scale := scaleOf(s)
	r.Mul(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)))
	if !r.IsInt() {
		return nil, fmt.Errorf("%s has more than %d decimal places", num, scale)
	}
	n := r.Num()
	length := n.BitLen()/8 + 1 // with room for the sign
	if size > length {
		length = size
	}
	if n.Sign() < 0 {
		n = new(big.Int).Add(n, new(big.Int).Lsh(big.NewInt(1), uint(length*8)))
	}
	return n.FillBytes(make([]byte, length)), nil
}
