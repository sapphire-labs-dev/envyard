// Package contract loads OpenAPI / AsyncAPI documents and validates JSON values against their schemas.
package contract

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/getkin/kin-openapi/openapi3"
	"gopkg.in/yaml.v3"
)

var (
	cacheMu sync.Mutex
	openAPI = map[string]*openapi3.T{}
	async   = map[string]*AsyncAPI{}
)

// LoadOpenAPI loads (and caches) an OpenAPI 3 document with its local $refs resolved.
func LoadOpenAPI(path string) (*openapi3.T, error) {
	cacheMu.Lock()
	defer cacheMu.Unlock()
	key := cacheKey(path)
	if doc, ok := openAPI[key]; ok {
		return doc, nil
	}
	loader := openapi3.NewLoader()
	// the default reader caches every file for the whole process, so a git checkout of another ref
	// at the same path would keep returning the old contract; our cache is keyed by file version
	loader.ReadFromURIFunc = openapi3.ReadFromURIPerLoader
	doc, err := loader.LoadFromFile(path)
	if err != nil {
		return nil, fmt.Errorf("cannot load OpenAPI %s: %v", path, err)
	}
	openAPI[key] = doc
	return doc, nil
}

// cacheKey identifies a version of a file: a git checkout replaces contracts at the same path.
func cacheKey(path string) string {
	st, err := os.Stat(path)
	if err != nil {
		return path
	}
	return fmt.Sprintf("%s|%d|%d", path, st.ModTime().UnixNano(), st.Size())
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

// LoadAsyncAPI loads an AsyncAPI 2.x or 3.x document (local $refs only).
func LoadAsyncAPI(path string) (*AsyncAPI, error) {
	cacheMu.Lock()
	defer cacheMu.Unlock()
	key := cacheKey(path)
	if a, ok := async[key]; ok {
		return a, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var raw any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("cannot parse AsyncAPI %s: %v", path, err)
	}
	root, ok := normalize(raw).(map[string]any)
	if !ok {
		return nil, fmt.Errorf("AsyncAPI %s: not a document", path)
	}
	resolved, err := inlineRefs(root, root, 0)
	if err != nil {
		return nil, fmt.Errorf("AsyncAPI %s: %v", path, err)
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
			a.Payloads[name] = a.Payloads[name] // declare even without payload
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
			a.Payloads[topic] = a.Payloads[topic]
			msgs, _ := c["messages"].(map[string]any)
			for _, m := range msgs {
				if err := addPayload(topic, m); err != nil {
					return nil, err
				}
			}
		}
	default:
		return nil, fmt.Errorf("AsyncAPI %s: unsupported version '%s' (2.x or 3.x)", path, version)
	}
	async[key] = a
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

// inlineRefs replaces local {"$ref": "#/a/b"} nodes with copies of their targets.
func inlineRefs(node any, root map[string]any, depth int) (any, error) {
	if depth > 32 {
		return nil, fmt.Errorf("$ref nesting too deep (cycle?)")
	}
	switch t := node.(type) {
	case map[string]any:
		if ref, ok := t["$ref"].(string); ok {
			target, err := lookup(root, ref)
			if err != nil {
				return nil, err
			}
			return inlineRefs(target, root, depth+1)
		}
		out := make(map[string]any, len(t))
		for k, v := range t {
			r, err := inlineRefs(v, root, depth)
			if err != nil {
				return nil, err
			}
			out[k] = r
		}
		return out, nil
	case []any:
		out := make([]any, len(t))
		for i, v := range t {
			r, err := inlineRefs(v, root, depth)
			if err != nil {
				return nil, err
			}
			out[i] = r
		}
		return out, nil
	}
	return node, nil
}

func lookup(root map[string]any, ref string) (any, error) {
	if !strings.HasPrefix(ref, "#/") {
		return nil, fmt.Errorf("only local $refs are supported (got %s)", ref)
	}
	var cur any = root
	for _, part := range strings.Split(ref[2:], "/") {
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("$ref %s not found", ref)
		}
		if cur, ok = m[part]; !ok {
			return nil, fmt.Errorf("$ref %s not found", ref)
		}
	}
	return cur, nil
}
