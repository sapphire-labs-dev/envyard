package contract

import (
	"fmt"
	"os"

	"github.com/getkin/kin-openapi/openapi3"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/sapphire-labs-dev/envyard/internal/protomsg"
)

// LoadProto loads a message of a .proto file (the first one if the name is empty) as a schema for Validate, in the
// JSON of package protomsg. No field is required: that is how Protobuf works.
func LoadProto(path, message string) (*openapi3.Schema, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	f, err := protomsg.Parse(string(data), nil)
	if err != nil {
		return nil, fmt.Errorf("cannot parse Protobuf %s (it may only import google/protobuf/*): %v", path, err)
	}
	md, err := protomsg.Message(f, message)
	if err != nil {
		return nil, fmt.Errorf("Protobuf %s: %v", path, err)
	}
	return fromProto(md, map[protoreflect.FullName]*openapi3.Schema{}), nil
}

// fromProto converts a message; named has those seen so far, which may be recursive.
func fromProto(md protoreflect.MessageDescriptor, named map[protoreflect.FullName]*openapi3.Schema) *openapi3.Schema {
	if f := protomsg.Wrapped(md); f != nil {
		return protoSingle(f, named)
	}
	if protomsg.WellKnown(md) {
		switch md.Name() {
		case "Timestamp", "Duration", "FieldMask":
			return typed("string")
		case "ListValue":
			return typed("array")
		case "Value":
			return &openapi3.Schema{}
		}
		return typed("object") // Struct, Any, Empty
	}
	if done, ok := named[md.FullName()]; ok {
		return done
	}
	out := typed("object")
	out.Properties = openapi3.Schemas{}
	named[md.FullName()] = out
	for i := range md.Fields().Len() {
		f := md.Fields().Get(i)
		var s *openapi3.Schema
		switch {
		case f.IsMap():
			s = typed("object")
			s.AdditionalProperties.Schema = openapi3.NewSchemaRef("", protoSingle(f.MapValue(), named))
		case f.IsList():
			s = typed("array")
			s.Items = openapi3.NewSchemaRef("", protoSingle(f, named))
		default:
			s = protoSingle(f, named)
			if f.HasPresence() {
				c := *s // a copy: the message itself is not nullable
				c.Nullable = true
				s = &c
			}
		}
		out.Properties[f.JSONName()] = openapi3.NewSchemaRef("", s)
	}
	return out
}

func protoSingle(f protoreflect.FieldDescriptor, named map[protoreflect.FullName]*openapi3.Schema) *openapi3.Schema {
	switch f.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return fromProto(f.Message(), named)
	case protoreflect.BoolKind:
		return typed("boolean")
	case protoreflect.StringKind, protoreflect.BytesKind:
		return typed("string")
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return typed("number")
	case protoreflect.EnumKind:
		if f.Enum().FullName() == "google.protobuf.NullValue" {
			return typed("null")
		}
		out := typed("string")
		for i := range f.Enum().Values().Len() {
			out.Enum = append(out.Enum, string(f.Enum().Values().Get(i).Name()))
		}
		return out
	}
	return typed("integer")
}
