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
	for _, st := range slices.Concat(f.BeforeFlow, f.BeforeScenario) {
		c.step(st, nil)
	}
	for _, s := range f.Scenarios {
		for _, stage := range s.Stages {
			for _, st := range stage.Setup {
				c.step(st, nil)
			}
			if stage.When != nil {
				c.step(*stage.When, nil)
			}
			for _, st := range stage.Thens {
				c.step(st, stage.When)
			}
		}
	}
	sort.SliceStable(c.diags, func(i, j int) bool { return c.diags[i].Line < c.diags[j].Line })
	return distinct(c.diags)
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

// step checks a line. The when is the trigger that a Then comes after.
func (c *checker) step(st Step, when *Step) {
	c.external(st)
	switch st.Kind {
	case HTTPRequest:
		c.httpRequest(st)
	case HTTPResponds:
		c.httpResponds(st, when)
	case MessageOutput:
		c.messageOutput(st)
	case MessageInput:
		if st.From != "" && st.Body == nil {
			return
		}
		c.message(st.Line, model.Address{Broker: st.Broker, Name: st.Topic}, st.Body, mode(st))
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
	case HTTPPoll:
		c.httpPoll(st)
	case RedisExec, RedisKey:
		c.redis(st)
	case Metrics:
		c.metrics(st)
	case Fault:
		c.hasService(st)
	case Restart:
		c.restart(st)
	}
}

// external reports what a service that never runs for real cannot do: it is only called.
func (c *checker) external(st Step) {
	name := st.Service
	if st.Kind == HTTPRequest && st.Role == Action {
		name = st.Target
	}
	if s := c.lw.Services[name]; s != nil && s.Manifest.External() && st.Kind != HTTPMock && st.Kind != Fault {
		c.err(st.Line, "[%s] is External: it does not run, so scenarios can only mock it and check the calls that it gets", name)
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
		for _, e := range contract.Validate(schema, jsonmatch.Blank(st.Body), mode(st)) {
			c.err(st.Line, "mocked response does not match the contract of [%s] %s %s (%d): %s",
				st.Service, st.Method, op.Template, st.Status, e)
		}
	}
}

func (c *checker) sql(st Step) {
	if strings.TrimSpace(st.SQL) == "" {
		c.err(st.Line, "the SQL is empty")
	}
	c.database(st, st.Language, "rows")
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

// maxObject is the biggest file that a scenario can write to S3.
const maxObject = 50 << 20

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
	if st.File != "" {
		switch info, err := os.Stat(st.File); {
		case err != nil || info.IsDir():
			c.err(st.Line, "file not found: %s", st.File)
		case info.Size() > maxObject:
			c.err(st.Line, "%s has %d MB: the limit is %d MB", st.File, info.Size()>>20, maxObject>>20)
		}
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

// mode says how much of the contract has to be there: all of it in what Envyard sends, but when a variable has the rest.
func mode(st Step) contract.Mode {
	switch {
	case st.Role == Expectation || st.From != "":
		return contract.Partial
	case len(jsonmatch.Names(st.Body)) > 0:
		return contract.Template
	}
	return contract.Full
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
	case st.From != "" && st.Body == nil: // all of it is in the variable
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

func (c *checker) httpResponds(st Step, w *Step) {
	if w == nil {
		return
	}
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

// hasService is for what only needs a service with an HTTP port.
func (c *checker) hasService(st Step) bool {
	s := c.service(st.Line, st.Service)
	return s != nil && c.hasHTTP(st.Line, s)
}

// httpPoll looks at the contract if the path is there. If not, it is an endpoint that nobody else calls.
func (c *checker) httpPoll(st Step) {
	if !c.hasService(st) {
		return
	}
	op := c.operation(-1, c.lw.Services[st.Service], st.Method, st.Path)
	if op == nil {
		return
	}
	schema, found := op.ResponseSchema(st.Status)
	if !found || !st.HasBody {
		return
	}
	for _, e := range contract.Validate(schema, jsonmatch.Blank(st.Body), contract.Partial) {
		c.err(st.Line, "response body does not match the contract of [%s] %s %s (%d): %s", st.Service, st.Method, op.Template, st.Status, e)
	}
}

func (c *checker) redis(st Step) {
	if st.Service != "" && c.service(st.Line, st.Service) == nil {
		return
	}
	for _, name := range c.lw.Names() {
		if _, ok := c.lw.Services[name].Manifest.Requires.Infra["redis"]; ok {
			return
		}
	}
	c.err(st.Line, "no service has redis in requires.infra: nothing would read or write this key")
}

func (c *checker) metrics(st Step) {
	s := c.service(st.Line, st.Service)
	if s != nil && s.Manifest.Worker && s.Manifest.Metrics.Port == 0 {
		c.err(st.Line, "[%s] is a worker: set 'metrics: {port: ...}' in its envyard.yaml to check its metrics", st.Service)
	}
}

func (c *checker) restart(st Step) {
	if c.service(st.Line, st.Service) == nil {
		return
	}
	env, _ := st.Body.(map[string]any)
	for _, name := range model.SortedKeys(env) {
		if _, text := env[name].(string); !text && env[name] != nil {
			c.err(st.Line, "the value of %s must be a string, or null to take the variable away", name)
		}
	}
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
	doc, err := contract.LoadOpenAPI(contract.Of(s, spec))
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

func (c *checker) messageOutput(st Step) {
	pub := c.service(st.Line, st.Service)
	if pub == nil {
		return
	}
	evs := pub.Manifest.Publishes(model.Address{Broker: st.Broker, Name: st.Topic})
	if len(evs) == 0 {
		var names []string
		for _, e := range pub.Manifest.Provides.Events {
			if a := e.Address(); a.Broker == st.Broker {
				names = append(names, a.Name)
			}
		}
		what := "topic"
		if st.Broker != model.Kafka {
			what = st.Broker
		}
		c.err(st.Line, "[%s] does not declare %s (%s) in provides.events (declared: %s)",
			st.Service, what, st.Topic, orNone(names))
		return
	}
	if st.HasBody {
		c.validateAny(st.Line, st.Topic, st.Body, pub, evs, contract.Partial)
	}
}

func (c *checker) kafkaMock(st Step) {
	if st.HasBody {
		c.message(st.Line, model.Address{Broker: model.Kafka, Name: st.Topic}, st.Body, contract.Partial)
	}
	c.message(st.Line, model.Address{Broker: model.Kafka, Name: st.Reply.Topic}, st.Reply.Body, contract.Template)
}

// message validates what goes through a topic or queue against the contract of whoever publishes it in the catalog.
func (c *checker) message(line int, to model.Address, body any, m contract.Mode) {
	if s, evs := c.lw.Publisher(to); s != nil {
		c.validateAny(line, to.Name, body, s, evs, m)
		return
	}
	what := "topic"
	if to.Broker != model.Kafka {
		what = to.Broker
	}
	c.warn(line, "no service declares %s (%s) in provides.events; the message cannot be validated", what, to.Name)
}

// validateAny accepts a message that matches one of the events. Otherwise it reports the problems with the first.
func (c *checker) validateAny(line int, topic string, body any, s *model.LoadedService, evs []model.Event, m contract.Mode) {
	before := len(c.diags)
	var first []Diagnostic
	for i, ev := range evs {
		c.validateMessage(line, topic, body, s, ev, m)
		got := slices.Clone(c.diags[before:])
		c.diags = c.diags[:before]
		if !hasErrors(got) {
			c.diags = append(c.diags, got...)
			return
		}
		if i == 0 {
			first = got
		}
	}
	c.diags = append(c.diags, first...)
}

func (c *checker) validateMessage(line int, topic string, body any, s *model.LoadedService, ev model.Event, m contract.Mode) {
	if ev.Avro != "" || ev.Proto != "" {
		kind := "Avro"
		load := func() (*openapi3.Schema, error) { return contract.LoadAvro(contract.Of(s, ev.Avro)) }
		if ev.Proto != "" {
			kind = "Protobuf"
			load = func() (*openapi3.Schema, error) {
				return contract.LoadProto(contract.Of(s, ev.Proto), ev.Message)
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
	doc, err := contract.LoadAsyncAPI(contract.Of(s, ev.AsyncAPI))
	if err != nil {
		c.err(line, "%v", err)
		return
	}
	payloads, ok := doc.Payloads[ev.ChannelName()]
	if !ok {
		c.err(line, "topic (%s) is not in %s of [%s] (declares: %s)",
			ev.ChannelName(), ev.AsyncAPI, s.Name, orNone(doc.Topics()))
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
