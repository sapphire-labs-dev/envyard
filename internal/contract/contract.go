// Package contract loads OpenAPI / AsyncAPI documents and validates JSON values against their schemas.
package contract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"
	"gopkg.in/yaml.v3"
)

// LoadOpenAPI loads (and caches) an OpenAPI 3 document with its $refs resolved, also those to other files.
func LoadOpenAPI(src Source) (*openapi3.T, error) {
	return load(src, "OpenAPI", openAPI)
}

func openAPI(r *reader) (*openapi3.T, error) {
	data, err := r.main()
	if err != nil {
		return nil, err
	}
	loader := openapi3.NewLoader()
	loader.IsExternalRefsAllowed = true
	loader.ReadFromURIFunc = func(_ *openapi3.Loader, u *url.URL) ([]byte, error) {
		if u.Scheme != "" || u.Host != "" {
			return nil, fmt.Errorf("$ref to %s: only files are supported", u)
		}
		return r.relative(strings.TrimPrefix(u.Path, "/"))
	}
	return loader.LoadFromDataWithPath(data, &url.URL{Path: "/" + r.name})
}

// OpenAPIText is an OpenAPI document in a single file, whatever it refers to.
func OpenAPIText(src Source) (string, error) {
	return load(src, "OpenAPI text of", func(r *reader) (string, error) {
		doc, err := openAPI(r) // not the cached one: it changes below
		if err != nil {
			return "", err
		}
		if len(r.files) == 1 {
			b, err := (&reader{Source: src}).main()
			return string(b), err
		}
		doc.InternalizeRefs(context.Background(), nil)
		b, err := doc.MarshalJSON()
		return string(b), err
	})
}

// Operation is an OpenAPI operation matched by method + concrete path.
type Operation struct {
	Template string // e.g. /inventory/{sku}
	Op       *openapi3.Operation
}

// FindOperation matches "GET /inventory/SKU-1" against the document paths. Literal segments win over templates.
func FindOperation(doc *openapi3.T, method, path string) (*Operation, error) {
	if i := strings.IndexAny(path, "?#"); i >= 0 {
		path = path[:i]
	}
	segs := split(path)
	best, bestScore := "", -1
	for tpl := range doc.Paths.Map() {
		t := split(tpl)
		if len(t) != len(segs) {
			continue
		}
		score, ok := 0, true
		for i := range t {
			switch {
			case strings.HasPrefix(t[i], "{") && strings.HasSuffix(t[i], "}"):
			case t[i] == segs[i]:
				score++
			default:
				ok = false
			}
		}
		if ok && score > bestScore {
			best, bestScore = tpl, score
		}
	}
	if best == "" {
		return nil, fmt.Errorf("no path matches %s (available: %s)", path, strings.Join(Operations(doc), ", "))
	}
	op := doc.Paths.Value(best).GetOperation(strings.ToUpper(method))
	if op == nil {
		return nil, fmt.Errorf("%s has no %s operation (available: %s)", best, method, strings.Join(Operations(doc), ", "))
	}
	return &Operation{Template: best, Op: op}, nil
}

// Operations lists "METHOD /path" of a document, sorted.
func Operations(doc *openapi3.T) []string {
	var out []string
	for tpl, item := range doc.Paths.Map() {
		for m := range item.Operations() {
			out = append(out, m+" "+tpl)
		}
	}
	sort.Strings(out)
	return out
}

func split(p string) []string { return strings.Split(strings.Trim(p, "/"), "/") }

// RequestSchema returns the JSON request body schema; required reports requestBody.required.
func (o *Operation) RequestSchema() (schema *openapi3.Schema, declared, required bool) {
	if o.Op.RequestBody == nil || o.Op.RequestBody.Value == nil {
		return nil, false, false
	}
	rb := o.Op.RequestBody.Value
	return jsonSchema(rb.Content), true, rb.Required
}

// ResponseSchema returns the JSON schema of a status (or "default"); found reports whether the status is declared.
func (o *Operation) ResponseSchema(status int) (schema *openapi3.Schema, found bool) {
	if o.Op.Responses == nil {
		return nil, false
	}
	r := o.Op.Responses.Value(strconv.Itoa(status))
	if r == nil {
		r = o.Op.Responses.Default()
	}
	if r == nil || r.Value == nil {
		return nil, false
	}
	return jsonSchema(r.Value.Content), true
}

// Statuses lists the declared response codes.
func (o *Operation) Statuses() []string {
	if o.Op.Responses == nil {
		return nil
	}
	keys := make([]string, 0)
	for k := range o.Op.Responses.Map() {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func jsonSchema(content openapi3.Content) *openapi3.Schema {
	if mt := content.Get("application/json"); mt != nil && mt.Schema != nil {
		return mt.Schema.Value
	}
	for ct, mt := range content {
		if strings.Contains(ct, "json") && mt.Schema != nil {
			return mt.Schema.Value
		}
	}
	return nil
}

// AsyncAPI is the minimal view Envyard needs: topic -> message payload schemas.
type AsyncAPI struct {
	Version  string
	Payloads map[string][]*openapi3.Schema
}

// Topics lists the topics declared in the document.
func (a *AsyncAPI) Topics() []string {
	out := make([]string, 0, len(a.Payloads))
	for t := range a.Payloads {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// LoadAsyncAPI loads an AsyncAPI 2.x or 3.x document with its $refs resolved, also those to other files.
func LoadAsyncAPI(src Source) (*AsyncAPI, error) {
	return load(src, "AsyncAPI", asyncAPI)
}

func asyncAPI(r *reader) (*AsyncAPI, error) {
	refs := &refResolver{r: r, docs: map[string]map[string]any{}}
	root, err := refs.doc(r.name)
	if err != nil {
		return nil, err
	}
	resolved, err := refs.inline(root, r.name, 0)
	if err != nil {
		return nil, err
	}
	doc := resolved.(map[string]any)
	version := fmt.Sprint(doc["asyncapi"])
	a := &AsyncAPI{Version: version, Payloads: map[string][]*openapi3.Schema{}}
	channels, _ := doc["channels"].(map[string]any)

	addPayload := func(topic string, msg any) error {
		m, ok := msg.(map[string]any)
		if !ok {
			return nil
		}
		if variants, ok := m["oneOf"].([]any); ok { // 2.x: message.oneOf
			for _, v := range variants {
				if vm, ok := v.(map[string]any); ok {
					if err := addOne(a, topic, vm["payload"]); err != nil {
						return err
					}
				}
			}
			return nil
		}
		return addOne(a, topic, m["payload"])
	}

	switch {
	case strings.HasPrefix(version, "2."):
		for name, ch := range channels {
			c, _ := ch.(map[string]any)
			declare(a, name)
			for _, opName := range []string{"publish", "subscribe"} {
				if op, ok := c[opName].(map[string]any); ok {
					if err := addPayload(name, op["message"]); err != nil {
						return nil, err
					}
				}
			}
		}
	case strings.HasPrefix(version, "3."):
		for id, ch := range channels {
			c, _ := ch.(map[string]any)
			topic := id
			if addr, ok := c["address"].(string); ok && addr != "" {
				topic = addr
			}
			declare(a, topic)
			msgs, _ := c["messages"].(map[string]any)
			for _, m := range msgs {
				if err := addPayload(topic, m); err != nil {
					return nil, err
				}
			}
		}
	default:
		return nil, fmt.Errorf("unsupported version '%s' (2.x or 3.x)", version)
	}
	return a, nil
}

func addOne(a *AsyncAPI, topic string, payload any) error {
	p, ok := payload.(map[string]any)
	if !ok {
		return nil
	}
	// 3.x multi-format schema: { schemaFormat, schema }
	if s, ok := p["schema"].(map[string]any); ok {
		if _, has := p["schemaFormat"]; has {
			p = s
		}
	}
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	var schema openapi3.Schema
	if err := json.Unmarshal(data, &schema); err != nil {
		return fmt.Errorf("payload of %s: %v", topic, err)
	}
	a.Payloads[topic] = append(a.Payloads[topic], &schema)
	return nil
}

// normalize converts YAML maps (map[string]any after yaml.v3, but nested values may be map[any]any) to JSON-like values.
func normalize(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, x := range t {
			t[k] = normalize(x)
		}
		return t
	case map[any]any:
		m := map[string]any{}
		for k, x := range t {
			m[fmt.Sprint(k)] = normalize(x)
		}
		return m
	case []any:
		for i, x := range t {
			t[i] = normalize(x)
		}
		return t
	}
	return v
}

// refResolver replaces $refs with copies of their targets: "#/a/b", "other.yaml#/a/b" or "other.yaml".
type refResolver struct {
	r    *reader
	docs map[string]map[string]any // by path
}

func (x *refResolver) doc(name string) (map[string]any, error) {
	if d, ok := x.docs[name]; ok {
		return d, nil
	}
	data, err := x.r.relative(name)
	if err != nil {
		return nil, err
	}
	var raw any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("%s: %v", name, err)
	}
	d, ok := normalize(raw).(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%s: not a document", name)
	}
	x.docs[name] = d
	return d, nil
}

// inline resolves a node of the document in, which its relative $refs start from.
func (x *refResolver) inline(node any, in string, depth int) (any, error) {
	if depth > 32 {
		return nil, fmt.Errorf("$ref nesting too deep (cycle?)")
	}
	switch t := node.(type) {
	case map[string]any:
		if ref, ok := t["$ref"].(string); ok {
			file, pointer, _ := strings.Cut(ref, "#")
			if strings.Contains(file, "://") {
				return nil, fmt.Errorf("$ref to %s: only files are supported", ref)
			}
			if file != "" {
				in = path.Join(path.Dir(in), file)
			}
			root, err := x.doc(in)
			if err != nil {
				return nil, fmt.Errorf("$ref %s: %w", ref, err)
			}
			target, err := lookup(root, pointer)
			if err != nil {
				return nil, fmt.Errorf("$ref %s not found", ref)
			}
			return x.inline(target, in, depth+1)
		}
		out := make(map[string]any, len(t))
		for k, v := range t {
			r, err := x.inline(v, in, depth)
			if err != nil {
				return nil, err
			}
			out[k] = r
		}
		return out, nil
	case []any:
		out := make([]any, len(t))
		for i, v := range t {
			r, err := x.inline(v, in, depth)
			if err != nil {
				return nil, err
			}
			out[i] = r
		}
		return out, nil
	}
	return node, nil
}

var errNotFound = errors.New("not found")

// lookup follows a JSON pointer ("/a/b"); an empty one is the whole document.
func lookup(root map[string]any, pointer string) (any, error) {
	if pointer == "" {
		return root, nil
	}
	var cur any = root
	for _, part := range strings.Split(strings.TrimPrefix(pointer, "/"), "/") {
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, errNotFound
		}
		if cur, ok = m[part]; !ok {
			return nil, errNotFound
		}
	}
	return cur, nil
}

// declare names a topic of the contract, also one without a payload.
func declare(a *AsyncAPI, topic string) {
	if _, ok := a.Payloads[topic]; !ok {
		a.Payloads[topic] = nil
	}
}
