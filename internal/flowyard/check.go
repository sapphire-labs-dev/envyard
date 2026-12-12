package flowyard

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"

	"github.com/sapphire-labs-dev/envyard/internal/contract"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/mongojson"
)

// Check validates a parsed file against the catalog and the contracts (docs/reference.md). No cluster needed.
func Check(lw *model.LoadedWorkspace, f *File) []Diagnostic {
	c := &checker{lw: lw, f: f}
	for _, st := range f.BeforeFlow {
		c.step(st, nil)
	}
	for _, st := range f.BeforeScenario {
		c.step(st, nil)
	}
	for i := range f.Scenarios {
		s := &f.Scenarios[i]
		for _, st := range s.Mocks {
			c.step(st, s)
		}
		if s.When != nil {
			c.step(*s.When, s)
		}
		for _, st := range s.Thens {
			c.step(st, s)
		}
	}
	sort.SliceStable(c.diags, func(i, j int) bool { return c.diags[i].Line < c.diags[j].Line })
	return c.diags
}

type checker struct {
	lw    *model.LoadedWorkspace
	f     *File
	diags []Diagnostic
}

func (c *checker) err(line int, format string, a ...any) {
	c.diags = append(c.diags, Diagnostic{File: c.f.Path, Line: line, Msg: fmt.Sprintf(format, a...)})
}

func (c *checker) warn(line int, format string, a ...any) {
	c.diags = append(c.diags, Diagnostic{File: c.f.Path, Line: line, Warning: true, Msg: fmt.Sprintf(format, a...)})
}

// service resolves a name in the catalog, reporting unknown ones.
func (c *checker) service(line int, name string) *model.LoadedService {
	s, ok := c.lw.Services[name]
	if !ok {
		c.err(line, "service [%s] is not in the workspace catalog (known: %s)", name, strings.Join(c.lw.Names(), ", "))
		return nil
	}
	return s
}

// hasHTTP reports an HTTP line about a worker.
func (c *checker) hasHTTP(line int, s *model.LoadedService) bool {
	if s.Manifest.Worker {
		c.err(line, "[%s] is a worker (worker: true): it has no HTTP port", s.Name)
	}
	return !s.Manifest.Worker
}

func (c *checker) step(st Step, sc *Scenario) {
	switch st.Kind {
	case HTTPRequest:
		c.httpRequest(st)
	case HTTPResponds:
		c.httpResponds(st, sc)
	case KafkaOutput:
		c.kafkaOutput(st)
	case KafkaInput:
		c.kafkaInput(st)
	case HTTPMock:
		c.httpMock(st)
	case KafkaMock:
		c.kafkaMock(st)
	case SQLExec, SQLQuery:
		c.sql(st)
	case MongoExec, MongoQuery:
		c.mongo(st)
	case S3Input, S3Output:
		c.s3(st)
	}
}

func (c *checker) httpMock(st Step) {
	s := c.service(st.Line, st.Service)
	if s == nil || !c.hasHTTP(st.Line, s) {
		return
	}
	op := c.operation(st.Line, s, st.Method, st.Path)
	if op == nil {
		return
	}
	schema, found := op.ResponseSchema(st.Status)
	if !found {
		c.err(st.Line, "%s %s of [%s] does not declare status %d (declared: %s)",
			st.Method, op.Template, st.Service, st.Status, strings.Join(op.Statuses(), ", "))
		return
	}
	if st.HasBody {
		// the stub is what callers receive: it must be a complete, valid response
		for _, e := range contract.Validate(schema, st.Body, contract.Full) {
			c.err(st.Line, "mocked response does not match the contract of [%s] %s %s (%d): %s",
				st.Service, st.Method, op.Template, st.Status, e)
		}
	}
}

func (c *checker) sql(st Step) {
	if strings.TrimSpace(st.SQL) == "" {
		c.err(st.Line, "the SQL is empty")
	}
	c.database(st, infra.SQL, "rows")
}

func (c *checker) mongo(st Step) {
	c.database(st, infra.Mongo, "documents")
	if st.Document == "" || len(st.filterVars()) > 0 { // {"$oid": "$id"} is only valid with the value
		return
	}
	if _, err := mongojson.Parse([]byte(st.Document)); err != nil {
		c.err(st.Line, "invalid MongoDB document: %v", err)
	}
}

func (c *checker) s3(st Step) {
	owners := c.lw.BucketOwners(st.Bucket)
	if st.Kind == S3Output {
		if c.service(st.Line, st.Service) == nil {
			return
		}
		if !slices.Contains(owners, st.Service) {
			c.err(st.Line, "[%s] does not declare bucket '%s' in requires.infra.s3.buckets", st.Service, st.Bucket)
		}
		return
	}
	if len(owners) == 0 {
		c.err(st.Line, "no service declares bucket '%s' in requires.infra.s3.buckets", st.Bucket)
	}
	for k := range st.Headers {
		if l := strings.ToLower(k); l != "content-type" && !strings.HasPrefix(l, "x-amz-meta-") {
			c.err(st.Line, "header '%s' is not one an object keeps: use Content-Type or x-amz-meta-...", k)
		}
	}
}

// database checks that the service of an instruction has such a database, and the expected result.
func (c *checker) database(st Step, lang infra.Language, what string) {
	s := c.service(st.Line, st.Service)
	if s == nil {
		return
	}
	if _, _, ok := infra.DatabaseOf(s, lang); !ok {
		c.err(st.Line, "[%s] has no database for [%s]: it does not declare %s in requires.infra", st.Service, lang,
			strings.Join(infra.Databases(lang), " or "))
	}
	if st.HasBody {
		switch st.Body.(type) {
		case []any, map[string]any:
		default:
			c.err(st.Line, "the expected result of a query is a list of %s [ {...} ] or one of them {...}", what)
		}
	}
}

func mode(st Step) contract.Mode {
	if st.Role == Action {
		return contract.Full
	}
	return contract.Partial
}

func (c *checker) httpRequest(st Step) {
	target := c.service(st.Line, st.Target)
	var caller *model.LoadedService
	if st.Service != "" {
		caller = c.service(st.Line, st.Service)
	}
	if caller != nil && target != nil {
		if _, ok := caller.Manifest.Requires.Services[st.Target]; !ok {
			c.err(st.Line, "[%s] does not declare [%s] in requires.services of its envyard.yaml, "+
				"so it cannot call it in the environment", st.Service, st.Target)
		}
	}
	if target == nil || !c.hasHTTP(st.Line, target) {
		return
	}
	op := c.operation(st.Line, target, st.Method, st.Path)
	if op == nil {
		return
	}
	schema, declared, required := op.RequestSchema()
	switch {
	case st.HasBody && !declared:
		c.err(st.Line, "%s %s of [%s] declares no request body, but the scenario sends one", st.Method, op.Template, st.Target)
	case !st.HasBody && declared && required && st.Role == Action:
		c.err(st.Line, "%s %s of [%s] requires a request body: add 'with {...}'", st.Method, op.Template, st.Target)
	case st.HasBody:
		for _, e := range contract.Validate(schema, jsonmatch.Blank(st.Body), mode(st)) {
			c.err(st.Line, "request body does not match the contract of [%s] %s %s: %s", st.Target, st.Method, op.Template, e)
		}
	}
}

func (c *checker) httpResponds(st Step, sc *Scenario) {
	if sc == nil || sc.When == nil {
		return
	}
	w := sc.When
	if w.Kind != HTTPRequest {
		c.err(st.Line, "'responds' checks the HTTP response of the trigger, but this scenario's When is not an HTTP call")
		return
	}
	if st.Service != w.Target {
		c.err(st.Line, "'responds' refers to the trigger's target [%s], not [%s]", w.Target, st.Service)
		return
	}
	target := c.lw.Services[w.Target]
	if target == nil {
		return // already reported on the When
	}
	op := c.operation(-1, target, w.Method, w.Path) // errors already reported on the When line
	if op == nil {
		return
	}
	schema, found := op.ResponseSchema(st.Status)
	if !found {
		c.err(st.Line, "%s %s of [%s] does not declare status %d (declared: %s)",
			w.Method, op.Template, w.Target, st.Status, strings.Join(op.Statuses(), ", "))
		return
	}
	if st.HasBody {
		for _, e := range contract.Validate(schema, jsonmatch.Blank(st.Body), contract.Partial) {
			c.err(st.Line, "response body does not match the contract of [%s] %s %s (%d): %s",
				w.Target, w.Method, op.Template, st.Status, e)
		}
	}
}

// loadContract loads a contract of a service, fetching it first if it is not in its repository.
func loadContract[T any](s *model.LoadedService, ref string, load func(path string) (T, error)) (T, error) {
	path, err := s.Contract(ref)
	if err != nil {
		var none T
		return none, err
	}
	return load(path)
}

// operation finds the OpenAPI operation; line < 0 suppresses diagnostics.
func (c *checker) operation(line int, s *model.LoadedService, method, path string) *contract.Operation {
	spec := s.Manifest.OpenAPIPath()
	if spec == "" {
		if line >= 0 {
			c.warn(line, "[%s] has no provides.http.openapi; %s %s cannot be validated", s.Name, method, path)
		}
		return nil
	}
	doc, err := loadContract(s, spec, contract.LoadOpenAPI)
	if err != nil {
		if line >= 0 {
			c.err(line, "%v", err)
		}
		return nil
	}
	op, err := contract.FindOperation(doc, method, path)
	if err != nil {
		if line >= 0 {
			c.err(line, "[%s] contract: %v", s.Name, err)
		}
		return nil
	}
	return op
}

func (c *checker) kafkaOutput(st Step) {
	pub := c.service(st.Line, st.Service)
	if pub == nil {
		return
	}
	ev, ok := pub.Manifest.PublishesTopic(st.Topic)
	if !ok {
		var topics []string
		for _, e := range pub.Manifest.Provides.Events {
			topics = append(topics, e.Topic)
		}
		c.err(st.Line, "[%s] does not declare topic (%s) in provides.events (declared: %s)",
			st.Service, st.Topic, orNone(topics))
		return
	}
	if st.HasBody {
		c.validateMessage(st.Line, st.Topic, st.Body, pub, ev, contract.Partial)
	}
}

func (c *checker) kafkaInput(st Step) {
	c.message(st.Line, st.Topic, st.Body, contract.Full)
}

func (c *checker) kafkaMock(st Step) {
	if st.HasBody {
		c.message(st.Line, st.Topic, st.Body, contract.Partial)
	}
	c.message(st.Line, st.Reply.Topic, st.Reply.Body, contract.Template)
}

// message validates what goes through a topic against the AsyncAPI of whoever publishes it in the catalog.
func (c *checker) message(line int, topic string, body any, m contract.Mode) {
	if s, ev, ok := c.lw.Publisher(topic); ok {
		c.validateMessage(line, topic, body, s, ev, m)
		return
	}
	c.warn(line, "no service declares topic (%s) in provides.events; the message cannot be validated", topic)
}

func (c *checker) validateMessage(line int, topic string, body any, s *model.LoadedService, ev model.Event, m contract.Mode) {
	if ev.Avro != "" || ev.Proto != "" {
		kind := "Avro"
		load := func() (*openapi3.Schema, error) { return loadContract(s, ev.Avro, contract.LoadAvro) }
		if ev.Proto != "" {
			kind = "Protobuf"
			load = func() (*openapi3.Schema, error) {
				return loadContract(s, ev.Proto, func(path string) (*openapi3.Schema, error) { return contract.LoadProto(path, ev.Message) })
			}
		}
		schema, err := load()
		if err != nil {
			c.err(line, "%v", err)
			return
		}
		for _, e := range contract.Validate(schema, jsonmatch.Blank(body), m) {
			c.err(line, "message does not match the %s schema of [%s] (%s): %s", kind, s.Name, topic, e)
		}
		return
	}
	if ev.AsyncAPI == "" {
		c.warn(line, "[%s] declares (%s) without asyncapi, avro or proto; the message cannot be validated", s.Name, topic)
		return
	}
	doc, err := loadContract(s, ev.AsyncAPI, contract.LoadAsyncAPI)
	if err != nil {
		c.err(line, "%v", err)
		return
	}
	payloads, ok := doc.Payloads[topic]
	if !ok {
		c.err(line, "topic (%s) is not in %s of [%s] (declares: %s)",
			topic, ev.AsyncAPI, s.Name, orNone(doc.Topics()))
		return
	}
	if len(payloads) == 0 {
		return
	}
	var first []string
	for i, p := range payloads {
		errs := contract.Validate(p, jsonmatch.Blank(body), m)
		if len(errs) == 0 {
			return
		}
		if i == 0 {
			first = errs
		}
	}
	for _, e := range first {
		c.err(line, "message does not match the AsyncAPI of [%s] (%s): %s", s.Name, topic, e)
	}
}

func orNone(list []string) string {
	if len(list) == 0 {
		return "none"
	}
	return strings.Join(list, ", ")
}

// Discover expands files and directories into .flowyard files (directories are walked recursively).
func Discover(paths []string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	add := func(p string) {
		if abs, err := filepath.Abs(p); err == nil && !seen[abs] {
			seen[abs] = true
			out = append(out, p)
		}
	}
	for _, p := range paths {
		st, err := os.Stat(p)
		if err != nil {
			return nil, model.Errorf("%s: not found", p)
		}
		if !st.IsDir() {
			add(p)
			continue
		}
		err = filepath.WalkDir(p, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				switch d.Name() {
				case ".git", ".envyard", "target", "node_modules", "testdata":
					if path != p {
						return filepath.SkipDir
					}
				}
				return nil
			}
			if strings.HasSuffix(d.Name(), Extension) {
				add(path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(out)
	return out, nil
}
