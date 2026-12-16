package contract

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"github.com/bufbuild/protocompile/ast"
	"github.com/bufbuild/protocompile/parser"
	"github.com/bufbuild/protocompile/reporter"
	"github.com/getkin/kin-openapi/openapi3"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/protomsg"
)

// LoadProto loads a message of a .proto file (the first one if the name is empty) as a schema for Validate, in the
// JSON of package protomsg. No field is required: that is how Protobuf works.
func LoadProto(src Source, message string) (*openapi3.Schema, error) {
	md, err := protoMessage(src, message)
	if err != nil {
		return nil, err
	}
	return fromProto(md, map[protoreflect.FullName]*openapi3.Schema{}), nil
}

func protoMessage(src Source, message string) (protoreflect.MessageDescriptor, error) {
	files, err := ProtoFiles(src)
	if err != nil {
		return nil, err
	}
	last := len(files) - 1
	imports := map[string]string{}
	for _, f := range files[:last] {
		imports[f.Name] = f.Text
	}
	var md protoreflect.MessageDescriptor
	f, err := protomsg.Parse(files[last].Text, imports)
	if err == nil {
		md, err = protomsg.Message(f, message)
	}
	if err != nil {
		return nil, fmt.Errorf("Protobuf %s of [%s]: %v", src, src.svc.Name, err)
	}
	return md, nil
}

// ProtoEndpoint is what the manifest of a service says of a request, if its bodies are Protobuf.
func ProtoEndpoint(s *model.LoadedService, method, path string) *model.ProtoEndpoint {
	if s == nil || s.Manifest.Provides.HTTP == nil {
		return nil
	}
	path, _, _ = strings.Cut(path, "?")
	parts := strings.Split(path, "/")
	for _, e := range s.Manifest.Provides.HTTP.Protobuf {
		m, template, _ := strings.Cut(e.Operation, " ")
		want := strings.Split(strings.TrimSpace(template), "/")
		if m == method && slices.EqualFunc(want, parts, func(w, p string) bool { return w == p || strings.HasPrefix(w, "{") && p != "" }) {
			return &e
		}
	}
	return nil
}

// ProtoEncode turns the JSON of a scenario into a message of a .proto file.
func ProtoEncode(src Source, message string, v any) ([]byte, error) {
	md, err := protoMessage(src, message)
	if err != nil {
		return nil, err
	}
	b, err := protomsg.EncodeRaw(md, v)
	if err != nil {
		return nil, fmt.Errorf("it is not a %s of %s: %w", md.Name(), src, err)
	}
	return b, nil
}

// ProtoDecode is the opposite of ProtoEncode.
func ProtoDecode(src Source, message string, data []byte) (any, error) {
	md, err := protoMessage(src, message)
	if err != nil {
		return nil, err
	}
	return protomsg.DecodeRaw(md, data)
}

// ProtoFile is a .proto file and the names of those it imports, without google/protobuf/*: everybody has them.
type ProtoFile struct {
	Name    string // as others import it
	Text    string
	Imports []string
}

// ProtoFiles returns a .proto file, the last one, and everything it imports, each after its own imports.
func ProtoFiles(src Source) ([]ProtoFile, error) {
	return load(src, "Protobuf", func(r *reader) ([]ProtoFile, error) {
		var out []ProtoFile
		state := map[string]bool{} // false: its imports are being read
		var add func(name string, text []byte) error
		add = func(name string, text []byte) error {
			node, err := parser.Parse(name, bytes.NewReader(text), reporter.NewHandler(nil))
			if err != nil {
				return err
			}
			f := ProtoFile{Name: name, Text: string(text)}
			for _, d := range node.Decls {
				imp, ok := d.(*ast.ImportNode)
				if !ok || strings.HasPrefix(imp.Name.AsString(), "google/protobuf/") {
					continue
				}
				dep := imp.Name.AsString()
				f.Imports = append(f.Imports, dep)
				if done, seen := state[dep]; seen {
					if !done {
						return fmt.Errorf("%s and %s import each other", name, dep)
					}
					continue
				}
				state[dep] = false
				b, err := r.proto(dep)
				if err == nil {
					err = add(dep, b)
				}
				if err != nil {
					return err
				}
				state[dep] = true
			}
			out = append(out, f)
			return nil
		}
		b, err := r.main()
		if err == nil {
			err = add(r.name, b)
		}
		return out, err
	})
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
