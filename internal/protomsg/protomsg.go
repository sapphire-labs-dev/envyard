// Package protomsg converts Protobuf messages to the JSON people write in scenarios, and back. It is the JSON
// mapping of Protobuf (lowerCamelCase names, enums by name, bytes in base64, timestamps in RFC 3339), except that
// 64-bit integers are numbers, fields that are not set are null and fields with their zero value are present.
package protomsg

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"

	"github.com/bufbuild/protocompile"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

const mainFile = "envyard/schema.proto"

// Parse reads a .proto file. Imports are the files it needs by path, besides google/protobuf/*. Sources may also be
// a base64 FileDescriptorProto, which is what some serializers register.
func Parse(source string, imports map[string]string) (protoreflect.FileDescriptor, error) {
	c := protocompile.Compiler{Resolver: protocompile.WithStandardImports(
		protocompile.ResolverFunc(func(path string) (protocompile.SearchResult, error) {
			src, ok := imports[path]
			if path == mainFile {
				src, ok = source, true
			}
			if !ok {
				return protocompile.SearchResult{}, protoregistry.NotFound
			}
			if fd := descriptor(src); fd != nil {
				fd.Name = proto.String(path)
				return protocompile.SearchResult{Proto: fd}, nil
			}
			return protocompile.SearchResult{Source: strings.NewReader(src)}, nil
		}))}
	files, err := c.Compile(context.Background(), mainFile)
	if err != nil {
		return nil, err
	}
	if files[0].Messages().Len() == 0 {
		return nil, errors.New("it has no message")
	}
	return files[0], nil
}

func descriptor(src string) *descriptorpb.FileDescriptorProto {
	b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(src))
	if err != nil || len(b) == 0 {
		return nil
	}
	var fd descriptorpb.FileDescriptorProto
	if proto.Unmarshal(b, &fd) != nil {
		return nil
	}
	return &fd
}

// Message finds a message of a file by name, with or without the package ("Order", "Order.Item"). An empty name is
// the first one.
func Message(f protoreflect.FileDescriptor, name string) (protoreflect.MessageDescriptor, error) {
	if name == "" {
		return f.Messages().Get(0), nil
	}
	var known []string
	var find func(protoreflect.MessageDescriptors) protoreflect.MessageDescriptor
	find = func(list protoreflect.MessageDescriptors) protoreflect.MessageDescriptor {
		for i := range list.Len() {
			m := list.Get(i)
			full := string(m.FullName())
			short := strings.TrimPrefix(full, string(f.Package())+".")
			if name == full || name == short {
				return m
			}
			if !m.IsMapEntry() {
				known = append(known, short)
			}
			if found := find(m.Messages()); found != nil {
				return found
			}
		}
		return nil
	}
	if m := find(f.Messages()); m != nil {
		return m, nil
	}
	return nil, fmt.Errorf("it has no message '%s' (it has: %s)", name, strings.Join(known, ", "))
}

// Encode turns JSON (numbers as json.Number) into a message, after the indexes that say which one of its file it is.
func Encode(md protoreflect.MessageDescriptor, v any) ([]byte, error) {
	b, err := EncodeRaw(md, v)
	if err != nil {
		return nil, err
	}
	var path []int
	for d := protoreflect.Descriptor(md); ; d = d.Parent() {
		if _, ok := d.(protoreflect.MessageDescriptor); !ok {
			break
		}
		path = append([]int{d.Index()}, path...)
	}
	return append(indexes(path), b...), nil
}

// EncodeRaw turns JSON (numbers as json.Number) into just a message.
func EncodeRaw(md protoreflect.MessageDescriptor, v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	m := dynamicpb.NewMessage(md)
	if err := protojson.Unmarshal(b, m); err != nil {
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(m)
}

// indexes is the position of a message: its length and the index at each level. The first message is just a 0.
func indexes(path []int) []byte {
	if len(path) == 1 && path[0] == 0 {
		return []byte{0}
	}
	out := protowire.AppendVarint(nil, protowire.EncodeZigZag(int64(len(path))))
	for _, i := range path {
		out = protowire.AppendVarint(out, protowire.EncodeZigZag(int64(i)))
	}
	return out
}

// Decode turns a message, with its indexes, into JSON (numbers as json.Number).
func Decode(f protoreflect.FileDescriptor, data []byte) (any, error) {
	next := func() (int, error) {
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return 0, io.ErrUnexpectedEOF
		}
		data = data[n:]
		return int(protowire.DecodeZigZag(v)), nil
	}
	depth, err := next()
	if err != nil {
		return nil, err
	}
	first := depth == 0
	if first {
		depth = 1
	}
	var md protoreflect.MessageDescriptor
	for list := f.Messages(); depth > 0; depth-- {
		i := 0
		if !first {
			if i, err = next(); err != nil {
				return nil, err
			}
		}
		if i < 0 || i >= list.Len() {
			return nil, fmt.Errorf("the schema has no message at index %d", i)
		}
		md = list.Get(i)
		list = md.Messages()
	}
	if md == nil {
		return nil, errors.New("invalid message indexes")
	}
	return DecodeRaw(md, data)
}

// DecodeRaw turns just a message into JSON (numbers as json.Number).
func DecodeRaw(md protoreflect.MessageDescriptor, data []byte) (any, error) {
	m := dynamicpb.NewMessage(md)
	if err := proto.Unmarshal(data, m); err != nil {
		return nil, err
	}
	return message(m)
}

// WellKnown says whether a message is one of google/protobuf/*, which have their own JSON.
func WellKnown(md protoreflect.MessageDescriptor) bool {
	return md.FullName().Parent() == "google.protobuf"
}

// Wrapped returns the value field of a wrapper such as google.protobuf.Int64Value, or nil.
func Wrapped(md protoreflect.MessageDescriptor) protoreflect.FieldDescriptor {
	if !WellKnown(md) || !strings.HasSuffix(string(md.Name()), "Value") || md.Fields().Len() != 1 {
		return nil // Value and ListValue are not wrappers: see below
	}
	f := md.Fields().Get(0)
	if f.Name() != "value" || f.IsList() {
		return nil
	}
	return f
}

func message(m protoreflect.Message) (any, error) {
	md := m.Descriptor()
	if f := Wrapped(md); f != nil {
		return single(f, m.Get(f))
	}
	if WellKnown(md) {
		b, err := protojson.Marshal(m.Interface())
		if err != nil && md.Name() == "Any" { // of a type this file does not have
			get := func(n protoreflect.Name) protoreflect.Value { return m.Get(md.Fields().ByName(n)) }
			return map[string]any{"@type": get("type_url").String(),
				"value": base64.StdEncoding.EncodeToString(get("value").Bytes())}, nil
		}
		if err != nil {
			return nil, err
		}
		return jsonmatch.Decode(string(b))
	}
	out := map[string]any{}
	for i := range md.Fields().Len() {
		f := md.Fields().Get(i)
		if f.HasPresence() && !m.Has(f) {
			if o := f.ContainingOneof(); o == nil || o.IsSynthetic() {
				out[f.JSONName()] = nil
			}
			continue
		}
		v, err := field(f, m.Get(f))
		if err != nil {
			return nil, err
		}
		out[f.JSONName()] = v
	}
	return out, nil
}

func field(f protoreflect.FieldDescriptor, v protoreflect.Value) (any, error) {
	switch {
	case f.IsMap():
		out := map[string]any{}
		var err error
		v.Map().Range(func(k protoreflect.MapKey, e protoreflect.Value) bool {
			out[k.String()], err = single(f.MapValue(), e)
			return err == nil
		})
		return out, err
	case f.IsList():
		out := []any{}
		for i := range v.List().Len() {
			e, err := single(f, v.List().Get(i))
			if err != nil {
				return nil, err
			}
			out = append(out, e)
		}
		return out, nil
	}
	return single(f, v)
}

func single(f protoreflect.FieldDescriptor, v protoreflect.Value) (any, error) {
	switch f.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return message(v.Message())
	case protoreflect.BoolKind:
		return v.Bool(), nil
	case protoreflect.StringKind:
		return v.String(), nil
	case protoreflect.BytesKind:
		return base64.StdEncoding.EncodeToString(v.Bytes()), nil
	case protoreflect.EnumKind:
		if f.Enum().FullName() == "google.protobuf.NullValue" {
			return nil, nil
		}
		if e := f.Enum().Values().ByNumber(v.Enum()); e != nil {
			return string(e.Name()), nil
		}
		return json.Number(fmt.Sprint(v.Enum())), nil // newer than the schema
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		switch n := v.Float(); {
		case math.IsNaN(n):
			return "NaN", nil
		case math.IsInf(n, 0):
			return strings.Replace(strings.TrimPrefix(fmt.Sprint(n), "+"), "Inf", "Infinity", 1), nil
		case f.Kind() == protoreflect.FloatKind:
			return json.Number(fmt.Sprint(float32(n))), nil
		default:
			return json.Number(fmt.Sprint(n)), nil
		}
	}
	return json.Number(v.String()), nil // every integer
}
