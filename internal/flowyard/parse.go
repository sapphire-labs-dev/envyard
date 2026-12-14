// Package flowyard reads .flowyard scenario files and checks them against the catalog and contracts.
package flowyard

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Extension of scenario files.
const Extension = ".flowyard"

// DefaultTimeout for each Then when no @timeout is given.
const DefaultTimeout = 10 * time.Second

// DefaultSettle is how long negative checks (Then not ...) watch after the trigger.
const DefaultSettle = 2 * time.Second

// Kind is the kind of an instruction.
type Kind int

// Instruction kinds, with the syntax each one comes from.
const (
	HTTPRequest   Kind = iota // [caller] [HTTP] METHOD path inputs [target] with json
	HTTPResponds              // [svc] [HTTP] responds status with json
	MessageInput              // [KAFKA_MESSAGE] inputs to (topic) with json; also [RABBITMQ] and [SQS]
	MessageOutput             // [svc] [KAFKA_MESSAGE] outputs to (topic) with json; also [RABBITMQ] and [SQS]
	HTTPMock                  // Mock [svc] [HTTP] METHOD path responds status with json
	SQLExec                   // [SQL] executes "statement" on [svc]; also [CRATE]
	SQLQuery                  // [svc] [SQL] query "select" with [rows]; also [CRATE]
	MongoExec                 // [MONGO] executes {command} on [svc]
	MongoQuery                // [svc] [MONGO] query (collection) {filter} with [documents]
	S3Input                   // [S3] inputs to (bucket/key) with content
	S3Output                  // [svc] [S3] outputs to (bucket/key) with content
	KafkaMock                 // Mock on (topic) with json outputs to (topic) with json
)

// Headers may come before the json of every HTTP and Kafka instruction: headers {...} with {...}

// Role says whether a step is an action Envyard performs or a check it verifies.
type Role int

// Step roles.
const (
	Action      Role = iota // When and hooks
	Expectation             // Then
)

// Step is one instruction.
type Step struct {
	Line    int
	Text    string // the instruction as written (keyword included), for reports
	Role    Role
	Kind    Kind
	Service string // HTTPRequest: caller (Then only); HTTPResponds/MessageOutput: the service
	Target  string // HTTPRequest: receiver
	Method  string
	Path    string
	Broker  string // MessageInput and MessageOutput: model.Kafka, RabbitMQ or SQS
	Topic   string // of a message: its address in the broker; KafkaMock: the topic it listens to
	Status  int
	SQL     string
	// Language is the kind of database of SQLExec and SQLQuery: infra.SQL or infra.Crate.
	Language infra.Language
	// Collection and Document are for MongoDB. Document is the filter of a query or the command, as JSON text: the
	// order of its fields matters.
	Collection string
	Document   string
	Bucket     string // S3
	Key        string // S3: in an output, * is any text
	File       string // S3Input: the content, instead of Body
	Negated    bool   // Then not ...
	HasBody    bool
	Body       any // decoded JSON (numbers as json.Number)
	Headers    map[string]string
	Reply      *Reply // KafkaMock: what it publishes when a message matches
}

// Reply is the message a KafkaMock publishes. It may use the variables its own "on" part captures.
type Reply struct {
	Topic   string
	Headers map[string]string
	Body    any
}

// Vars are the variables ($name) of the step's headers and JSON, without those of the reply.
func (st Step) Vars() []string {
	names := append(varsOf(st.Headers, st.Body), st.filterVars()...)
	slices.Sort(names)
	return slices.Compact(names)
}

// filterVars are the variables of the filter of a MongoQuery, which only uses them. In a command, "$name" is a field.
func (st Step) filterVars() []string {
	if st.Kind != MongoQuery {
		return nil
	}
	return jsonmatch.NamesInText(st.Document)
}

func varsOf(headers map[string]string, body any) []string {
	names := jsonmatch.Names(body)
	for _, v := range headers {
		names = append(names, jsonmatch.Names(v)...)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// IsMock says whether the step is a Mock line.
func (st Step) IsMock() bool { return st.Kind == HTTPMock || st.Kind == KafkaMock }

// Tag is @name or @name('arg').
type Tag struct {
	Name string
	Arg  string
	Line int
}

// Scenario is a trigger plus checks.
type Scenario struct {
	Name    string
	Line    int
	Tags    []Tag
	Mocks   []Step // Mock lines before the When; they last for this scenario only
	When    *Step
	Thens   []Step
	Timeout time.Duration
	Settle  time.Duration // how long negative checks watch
	Reset   bool          // @reset: clean databases, Redis and Kafka lag before the scenario
}

// File is a parsed .flowyard file.
type File struct {
	Path           string
	Flow           string
	Tags           []Tag
	Timeout        time.Duration
	Settle         time.Duration
	Reset          bool
	BeforeFlow     []Step
	BeforeScenario []Step
	Scenarios      []Scenario
}

// Diagnostic is an error or warning at a file position.
type Diagnostic struct {
	File    string
	Line    int
	Warning bool
	Msg     string
}

// String formats the diagnostic like a compiler message: file:line: level: message.
func (d Diagnostic) String() string {
	level := "error"
	if d.Warning {
		level = "warning"
	}
	return fmt.Sprintf("%s:%d: %s: %s", d.File, d.Line, level, d.Msg)
}

var (
	tagRe        = regexp.MustCompile(`@([A-Za-z_][\w-]*)(?:\(\s*'([^']*)'\s*\))?`)
	flowName     = regexp.MustCompile(`^[\pL\pN][\pL\pN ._-]{0,99}$`)
	tagLineRe    = regexp.MustCompile(`^(@[A-Za-z_][\w-]*(\(\s*'[^']*'\s*\))?\s*)+$`)
	svc          = `\[([A-Za-z0-9_.-]+)\]`
	httpReqRe    = regexp.MustCompile(`(?s)^(?:` + svc + `\s+)?\[HTTP\]\s+([A-Za-z]+)\s+(\S+)\s+inputs\s+` + svc + `(?:\s+with\s+(.*))?$`)
	httpRespRe   = regexp.MustCompile(`(?s)^` + svc + `\s+\[HTTP\]\s+responds\s+(\d{3})(?:\s+with\s+(.*))?$`)
	mockRe       = regexp.MustCompile(`(?s)^Mock\s+` + svc + `\s+\[HTTP\]\s+([A-Za-z]+)\s+(\S+)\s+responds\s+(\d{3})(?:\s+with\s+(.*))?$`)
	sqlString    = `("(?:[^"\\]|\\.)*")`
	sqlExecRe    = regexp.MustCompile(`(?s)^\[(SQL|CRATE)\]\s+executes\s+` + sqlString + `\s+on\s+` + svc + `$`)
	sqlQueryRe   = regexp.MustCompile(`(?s)^` + svc + `\s+\[(SQL|CRATE)\]\s+query\s+` + sqlString + `(?:\s+with\s+(.*))?$`)
	mongoExecRe  = regexp.MustCompile(`(?s)^\[MONGO\]\s+executes\s+(\{.*\})\s+on\s+` + svc + `$`)
	mongoQueryRe = regexp.MustCompile(`(?s)^` + svc + `\s+\[MONGO\]\s+query\s+\(([^)]+)\)(?:\s+(\{.*\}))?$`)
	s3Re         = regexp.MustCompile(`(?s)^(?:` + svc + `\s+)?\[S3\]\s+(inputs|outputs)\s+to\s+\(\s*([^/()\s]+)/([^()]+)\)(?:\s+with\s+(.*))?$`)
	fromRe       = regexp.MustCompile(`\s+from\s+"([^"\n]+)"$`)
	kafkaRe      = regexp.MustCompile(`(?s)^(?:` + svc + `\s+)?\[(KAFKA_MESSAGE|RABBITMQ|SQS)\]\s+(inputs|outputs)\s+to\s+\(([^)]+)\)(?:\s+with\s+(.*))?$`)
	brokers      = map[string]string{"KAFKA_MESSAGE": model.Kafka, "RABBITMQ": model.RabbitMQ, "SQS": model.SQS}
	methods      = []string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
)

// ParseFile reads and parses a file.
func ParseFile(path string) (*File, []Diagnostic) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, []Diagnostic{{File: path, Line: 0, Msg: err.Error()}}
	}
	return Parse(path, string(data))
}

type section int

const (
	secHeader section = iota
	secBeforeFlow
	secBeforeScenario
	secScenario
)

// Parse parses the content of a .flowyard file. It keeps going after errors to report as many as possible.
func Parse(file, content string) (*File, []Diagnostic) {
	f := &File{Path: file}
	var diags []Diagnostic
	errAt := func(line int, format string, a ...any) {
		diags = append(diags, Diagnostic{File: file, Line: line, Msg: fmt.Sprintf(format, a...)})
	}

	lines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")
	sec := secHeader
	var pending []Tag // tags waiting for the next Scenario (or the file, if none came yet)
	var cur *Scenario
	flushScenario := func() {
		if cur != nil {
			if cur.When == nil {
				errAt(cur.Line, "scenario '%s' has no When", cur.Name)
			}
			f.Scenarios = append(f.Scenarios, *cur)
			cur = nil
		}
	}

	// A tag group (consecutive tag lines) directly above "Scenario:" belongs to that scenario.
	// A tag group in the header followed by anything else (blank line, hook) belongs to the file.
	releasePending := func() {
		if len(pending) == 0 {
			return
		}
		if sec == secHeader {
			f.Tags = append(f.Tags, pending...)
		} else {
			errAt(pending[0].Line, "tag @%s must be directly above a 'Scenario:' line", pending[0].Name)
		}
		pending = nil
	}

	for i := 0; i < len(lines); i++ {
		lineNo := i + 1
		text := strings.TrimSpace(lines[i])
		if strings.HasPrefix(text, "#") {
			continue
		}
		if text == "" {
			releasePending()
			continue
		}

		switch {
		case tagLineRe.MatchString(text):
			for _, m := range tagRe.FindAllStringSubmatch(text, -1) {
				pending = append(pending, Tag{Name: m[1], Arg: m[2], Line: lineNo})
			}
			continue

		case text == "Before Flow:" || text == "Before Scenario:":
			flushScenario()
			releasePending()
			if text == "Before Flow:" {
				if sec >= secBeforeFlow {
					errAt(lineNo, "'Before Flow:' must come once, before 'Before Scenario:' and the scenarios")
				}
				sec = secBeforeFlow
			} else {
				if sec >= secBeforeScenario {
					errAt(lineNo, "'Before Scenario:' must come once, before the scenarios")
				}
				sec = secBeforeScenario
			}
			continue

		case strings.HasPrefix(text, "Scenario:"):
			flushScenario()
			sec = secScenario
			name := strings.TrimSpace(strings.TrimPrefix(text, "Scenario:"))
			if name == "" {
				errAt(lineNo, "scenario name is empty")
			}
			for _, s := range f.Scenarios {
				if s.Name == name {
					errAt(lineNo, "duplicate scenario name '%s' (first at line %d)", name, s.Line)
				}
			}
			cur = &Scenario{Name: name, Line: lineNo, Tags: pending}
			pending = nil
			continue
		}

		// an instruction: maybe with a keyword, maybe spanning lines (JSON)
		keyword := ""
		instr := text
		for _, kw := range []string{"When", "Then"} {
			if strings.HasPrefix(text, kw+" ") {
				keyword, instr = kw, strings.TrimSpace(text[len(kw):])
			}
		}
		instr, consumed := joinJSON(instr, lines[i+1:])
		i += consumed
		releasePending()
		display := strings.TrimSpace(keyword + " " + instr)
		parseAt := func(text string, role Role) (Step, string) {
			st, err := parseInstruction(text, role, lineNo)
			if st.File != "" {
				st.File = filepath.Join(filepath.Dir(file), st.File)
			}
			st.Text = display
			return st, err
		}

		switch sec {
		case secHeader:
			errAt(lineNo, "unexpected line before any 'Before ...:' or 'Scenario:' block: %s", short(text))
			continue
		case secBeforeFlow, secBeforeScenario:
			if keyword != "" {
				errAt(lineNo, "hooks take actions without When/Then: %s", short(text))
				continue
			}
			st, err := parseAt(instr, Action)
			if err != "" {
				errAt(lineNo, "%s", err)
				continue
			}
			if sec == secBeforeFlow {
				f.BeforeFlow = append(f.BeforeFlow, st)
			} else {
				f.BeforeScenario = append(f.BeforeScenario, st)
			}
		case secScenario:
			switch keyword {
			case "When":
				if cur.When != nil {
					errAt(lineNo, "scenario '%s' already has a When (line %d); a scenario has exactly one trigger", cur.Name, cur.When.Line)
					continue
				}
				if len(cur.Thens) > 0 {
					errAt(lineNo, "When must be the first line of the scenario")
					continue
				}
				st, err := parseAt(instr, Action)
				if err != "" {
					errAt(lineNo, "%s", err)
					continue
				}
				cur.When = &st
			case "Then":
				negated := false
				if strings.HasPrefix(instr, "not ") {
					negated, instr = true, strings.TrimSpace(instr[4:])
				}
				st, err := parseAt(instr, Expectation)
				if err != "" {
					errAt(lineNo, "%s", err)
					continue
				}
				if negated {
					if st.Kind != HTTPRequest && st.Kind != MessageOutput && st.Kind != S3Output {
						errAt(lineNo, "'Then not' works with HTTP calls, Kafka outputs and S3 outputs only")
						continue
					}
					st.Negated = true
				}
				cur.Thens = append(cur.Thens, st)
			case "":
				if !strings.HasPrefix(instr, "Mock ") {
					errAt(lineNo, "expected 'When ...', 'Then ...' or 'Mock ...' inside a scenario: %s", short(text))
					continue
				}
				if cur.When != nil {
					errAt(lineNo, "Mock lines come before the When (they must be in place when the trigger runs)")
					continue
				}
				st, err := parseAt(instr, Action)
				if err != "" {
					errAt(lineNo, "%s", err)
					continue
				}
				cur.Mocks = append(cur.Mocks, st)
			default:
				errAt(lineNo, "expected 'When ...' or 'Then ...' inside a scenario: %s", short(text))
			}
		}
	}
	flushScenario()
	releasePending()

	// file tags
	var flows []Tag
	for _, t := range f.Tags {
		switch t.Name {
		case "flow":
			flows = append(flows, t)
		case "timeout":
			f.Timeout = duration(t, errAt)
		case "settle":
			f.Settle = duration(t, errAt)
		case "reset":
			f.Reset = true
		default:
			errAt(t.Line, "unknown file tag @%s (supported: @flow, @timeout, @settle, @reset)", t.Name)
		}
	}
	switch {
	case len(flows) == 0:
		errAt(1, "missing @flow('name') at the top of the file")
	case len(flows) > 1:
		errAt(flows[1].Line, "only one @flow per file")
	case strings.TrimSpace(flows[0].Arg) == "":
		errAt(flows[0].Line, "@flow needs a name: @flow('checkout')")
	default:
		f.Flow = strings.TrimSpace(flows[0].Arg)
		if !flowName.MatchString(f.Flow) { // it also names a folder
			errAt(flows[0].Line, "invalid flow name '%s' (letters, digits, spaces, '.', '_' and '-', starting with a letter or digit)", f.Flow)
		}
	}
	if f.Timeout == 0 {
		f.Timeout = DefaultTimeout
	}
	if f.Settle == 0 {
		f.Settle = DefaultSettle
	}

	// scenario tags
	for si := range f.Scenarios {
		s := &f.Scenarios[si]
		s.Timeout, s.Settle, s.Reset = f.Timeout, f.Settle, f.Reset
		for _, t := range s.Tags {
			switch t.Name {
			case "timeout":
				s.Timeout = duration(t, errAt)
			case "settle":
				s.Settle = duration(t, errAt)
			case "reset":
				s.Reset = true
			case "flow":
				errAt(t.Line, "@flow belongs at the top of the file, not on a scenario")
			default:
				errAt(t.Line, "unknown scenario tag @%s (supported: @timeout, @settle, @reset)", t.Name)
			}
		}
	}
	checkVars(f, errAt)
	if len(f.Scenarios) == 0 {
		errAt(1, "the file has no Scenario")
	}
	return f, diags
}

func duration(t Tag, errAt func(int, string, ...any)) time.Duration {
	d, err := time.ParseDuration(t.Arg)
	if err != nil || d <= 0 {
		errAt(t.Line, "@%s('%s'): expected a duration like '15s' or '1m'", t.Name, t.Arg)
		return 0
	}
	return d
}

// parseInstruction understands the instruction text (without When/Then).
func parseInstruction(text string, role Role, line int) (Step, string) {
	if strings.HasPrefix(text, "Mock on ") {
		return parseKafkaMock(text, role, line)
	}
	st := Step{Line: line, Role: role}
	var body string

	if m := fromRe.FindStringSubmatch(text); m != nil && strings.Contains(text, "[S3]") {
		st.File, text = m[1], strings.TrimSuffix(text, m[0])
	}
	head, headers, with, errText := cutTail(text)
	if errText != "" {
		return st, errText
	}
	st.Headers = headers
	if headers != nil {
		if strings.Contains(head, "[SQL]") || strings.Contains(head, "[CRATE]") || strings.Contains(head, "[MONGO]") {
			return st, "database instructions have no headers"
		}
		text = head
		if with != "" {
			text += " with " + with
		}
	}

	switch {
	case mockRe.MatchString(text):
		m := mockRe.FindStringSubmatch(text)
		st.Kind, st.Service, st.Method, st.Path = HTTPMock, m[1], strings.ToUpper(m[2]), m[3]
		st.Status, _ = strconv.Atoi(m[4])
		body = m[5]
		if role == Expectation {
			return st, "Mock sets up a stub: write it before the When, without Then"
		}
		if !slices.Contains(methods, st.Method) {
			return st, fmt.Sprintf("unknown HTTP method '%s' (use %s)", m[2], strings.Join(methods, ", "))
		}
		if !strings.HasPrefix(st.Path, "/") {
			return st, fmt.Sprintf("HTTP path must start with '/': %s", st.Path)
		}
	case sqlExecRe.MatchString(text):
		m := sqlExecRe.FindStringSubmatch(text)
		st.Kind, st.Language, st.Service = SQLExec, infra.Language(m[1]), m[3]
		q, err := strconv.Unquote(m[2])
		if err != nil {
			return st, "invalid SQL string: " + err.Error()
		}
		st.SQL = q
		if role == Expectation {
			return st, fmt.Sprintf("'executes' is an action; to check the database use: Then [svc] [%s] query \"SELECT ...\" with [...]", st.Language)
		}
		return st, ""
	case sqlQueryRe.MatchString(text):
		m := sqlQueryRe.FindStringSubmatch(text)
		st.Kind, st.Service, st.Language, body = SQLQuery, m[1], infra.Language(m[2]), m[4]
		q, err := strconv.Unquote(m[3])
		if err != nil {
			return st, "invalid SQL string: " + err.Error()
		}
		st.SQL = q
		if role == Action {
			return st, fmt.Sprintf("'query' is a check: use it with Then (to change data, use [%s] executes \"...\" on [svc])", st.Language)
		}
	case mongoExecRe.MatchString(text):
		m := mongoExecRe.FindStringSubmatch(text)
		st.Kind, st.Document, st.Service = MongoExec, m[1], m[2]
		if role == Expectation {
			return st, "'executes' is an action; to check the database use: Then [svc] [MONGO] query (collection) {filter} with [...]"
		}
		if _, err := decodeJSON(st.Document); err != nil {
			return st, "invalid JSON after 'executes': " + err.Error()
		}
		return st, ""
	case mongoQueryRe.MatchString(head):
		m := mongoQueryRe.FindStringSubmatch(head)
		st.Kind, st.Service, st.Collection, st.Document, body = MongoQuery, m[1], strings.TrimSpace(m[2]), m[3], with
		if role == Action {
			return st, "'query' is a check: use it with Then (to change data, use [MONGO] executes {...} on [svc])"
		}
		if st.Document != "" {
			if _, err := decodeJSON(st.Document); err != nil {
				return st, "invalid JSON in the filter: " + err.Error()
			}
		}
	case httpRespRe.MatchString(text):
		m := httpRespRe.FindStringSubmatch(text)
		st.Kind, st.Service = HTTPResponds, m[1]
		st.Status, _ = strconv.Atoi(m[2])
		body = m[3]
		if role == Action {
			return st, "'responds' is a check: use it with Then"
		}
	case httpReqRe.MatchString(text):
		m := httpReqRe.FindStringSubmatch(text)
		st.Kind, st.Service, st.Method, st.Path, st.Target = HTTPRequest, m[1], strings.ToUpper(m[2]), m[3], m[4]
		body = m[5]
		if !slices.Contains(methods, st.Method) {
			return st, fmt.Sprintf("unknown HTTP method '%s' (use %s)", m[2], strings.Join(methods, ", "))
		}
		if !strings.HasPrefix(st.Path, "/") {
			return st, fmt.Sprintf("HTTP path must start with '/': %s", st.Path)
		}
		if role == Action && st.Service != "" {
			return st, fmt.Sprintf("an action is performed by Envyard; drop the caller [%s]", st.Service)
		}
		if role == Expectation && st.Service == "" {
			return st, "a Then HTTP check needs the caller: Then [caller] [HTTP] METHOD /path inputs [target]"
		}
	case s3Re.MatchString(text):
		m := s3Re.FindStringSubmatch(text)
		st.Service, st.Bucket, st.Key, body = m[1], m[3], strings.TrimSpace(m[4]), m[5]
		st.Kind = S3Output
		if m[2] == "inputs" {
			st.Kind = S3Input
		}
		switch {
		case st.Kind == S3Input && role == Expectation:
			return st, "a Then S3 check uses 'outputs': Then [svc] [S3] outputs to (bucket/key) with ..."
		case st.Kind == S3Output && role == Action:
			return st, "'outputs' is a check: use it with Then (to write an object, use [S3] inputs to (bucket/key) with ...)"
		case st.Kind == S3Input && st.Service != "":
			return st, fmt.Sprintf("an action is performed by Envyard; drop the service [%s]", st.Service)
		case st.Kind == S3Output && st.Service == "":
			return st, "an S3 output check needs the service: Then [svc] [S3] outputs to (bucket/key)"
		case st.Kind == S3Output && st.File != "":
			return st, "'from' is for writing objects; a check compares the content with 'with'"
		case st.File != "" && (path.IsAbs(filepath.ToSlash(st.File)) || filepath.IsAbs(st.File)):
			return st, "the file of 'from' is relative to the folder of the .flowyard file"
		case st.File != "" && strings.TrimSpace(body) != "":
			return st, "an S3 object has one content: 'with' or 'from', not both"
		case st.Kind == S3Input && st.File == "" && strings.TrimSpace(body) == "":
			return st, "writing an S3 object needs its content: with {...}, with \"text\" or from \"file\""
		case st.Kind == S3Input && strings.Contains(st.Key, "*"):
			return st, "the key of an object to write cannot have *"
		}
	case kafkaRe.MatchString(text):
		m := kafkaRe.FindStringSubmatch(text)
		st.Service, st.Broker, st.Topic, body = m[1], brokers[m[2]], strings.TrimSpace(m[4]), m[5]
		tag := "[" + m[2] + "]"
		if m[3] == "inputs" {
			st.Kind = MessageInput
			if role == Expectation {
				return st, "a Then message check uses 'outputs': Then [svc] " + tag + " outputs to (" + st.Topic + ") with {...}"
			}
			if st.Service != "" {
				return st, fmt.Sprintf("an action is performed by Envyard; drop the publisher [%s]", st.Service)
			}
		} else {
			st.Kind = MessageOutput
			if role == Action {
				return st, "'outputs' is a check: use it with Then (to publish, use " + tag + " inputs to (" + st.Topic + "))"
			}
			if st.Service == "" {
				return st, "a message check needs the publisher: Then [svc] " + tag + " outputs to (" + st.Topic + ")"
			}
		}
		if st.Kind == MessageInput && strings.TrimSpace(body) == "" {
			return st, "publishing a message needs 'with {...}'"
		}
		if strings.Contains(st.Topic, "*") && (st.Kind == MessageInput || st.Broker != model.RabbitMQ) {
			return st, "only a [RABBITMQ] check can have * in its name"
		}
	default:
		return st, "cannot understand instruction: " + short(text) +
			" (expected [HTTP] ... inputs [svc], [svc] [HTTP] responds NNN, [KAFKA_MESSAGE] inputs|outputs to (topic), " +
			"[RABBITMQ] inputs|outputs to (exchange/routing.key) or (queue), [SQS] inputs|outputs to (queue), " +
			"Mock [svc] [HTTP] ... responds NNN, Mock on (topic) ... outputs to (topic), [SQL] executes \"...\" on [svc], [svc] [SQL] query \"...\" (or [CRATE] for both), " +
			"[MONGO] executes {...} on [svc], [svc] [MONGO] query (collection) {...}, " +
			"[S3] inputs to (bucket/key) or [svc] [S3] outputs to (bucket/key))"
	}

	if strings.TrimSpace(body) != "" {
		v, err := decodeJSON(body)
		if err != nil {
			return st, "invalid JSON after 'with': " + err.Error()
		}
		st.HasBody, st.Body = true, v
	}
	return st, ""
}

func decodeJSON(s string) (any, error) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, fmt.Errorf("unexpected text after the JSON value")
	}
	return v, nil
}

// joinJSON appends the following lines that belong to the instruction: while the JSON after 'headers' or 'with'
// has unbalanced brackets, and those that start with 'headers {', 'with {' or 'outputs to ('.
// It returns the joined text and how many extra lines were consumed.
func joinJSON(text string, rest []string) (string, int) {
	var buf bytes.Buffer
	buf.WriteString(text)
	depth := 0
	if strings.Contains(text, "[MONGO]") { // its JSON does not come after a word
		depth = bracketDepth(text)
	} else if i := firstWord(text, "headers", "with"); i >= 0 {
		depth = bracketDepth(text[i:])
	}
	n := 0
	for n < len(rest) && (depth > 0 || continuationRe.MatchString(rest[n])) {
		next := rest[n]
		n++
		buf.WriteString("\n")
		buf.WriteString(next)
		depth += bracketDepth(next)
	}
	return buf.String(), n
}

var continuationRe = regexp.MustCompile(`^\s*(headers\s+\{|with\s+[\[{"]|outputs\s+to\s+\()`)

// firstWord returns where the first of the words starts, outside JSON and quoted strings, or -1.
func firstWord(s string, words ...string) int {
	depth, inStr, esc := 0, false, false
	space := func(i int) bool { return i >= len(s) || strings.ContainsRune(" \t\n", rune(s[i])) }
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case esc:
			esc = false
		case inStr:
			esc, inStr = c == '\\', c != '"'
		case c == '"':
			inStr = true
		case c == '{' || c == '[':
			depth++
		case c == '}' || c == ']':
			depth--
		case depth == 0 && i > 0 && space(i-1):
			for _, w := range words {
				if strings.HasPrefix(s[i:], w) && space(i+len(w)) {
					return i
				}
			}
		}
	}
	return -1
}

// cutTail splits "<head> headers {...} with <json>" (both optional). The error is for the user.
func cutTail(text string) (head string, headers map[string]string, body, errText string) {
	i := firstWord(text, "headers", "with")
	if i < 0 {
		return text, nil, "", ""
	}
	head, rest := strings.TrimSpace(text[:i]), text[i:]
	if after, ok := strings.CutPrefix(rest, "headers"); ok {
		dec := json.NewDecoder(strings.NewReader(after))
		raw := map[string]any{}
		if err := dec.Decode(&raw); err != nil {
			return head, nil, "", "invalid JSON after 'headers': " + err.Error()
		}
		headers = map[string]string{}
		for k, v := range raw {
			s, ok := v.(string)
			if !ok {
				return head, nil, "", fmt.Sprintf("the value of header '%s' must be a string", k)
			}
			headers[k] = s
		}
		rest = strings.TrimSpace(after[dec.InputOffset():])
		if rest == "" {
			return head, headers, "", ""
		}
	}
	body, ok := strings.CutPrefix(rest, "with")
	if !ok {
		return head, headers, "", "expected 'with' after the headers: " + short(rest)
	}
	return head, headers, strings.TrimSpace(body), ""
}

var (
	mockOnRe  = regexp.MustCompile(`^Mock\s+on\s+\(([^)]+)\)$`)
	mockOutRe = regexp.MustCompile(`^outputs\s+to\s+\(([^)]+)\)$`)
)

// parseKafkaMock understands Mock on (topic) [headers] [with] outputs to (topic) [headers] with.
func parseKafkaMock(text string, role Role, line int) (Step, string) {
	const syntax = "a Kafka mock is: Mock on (topic) with {...} outputs to (topic) with {...}"
	st := Step{Line: line, Role: role, Kind: KafkaMock}
	if role == Expectation {
		return st, "Mock sets up a stub: write it before the When, without Then"
	}
	i := firstWord(text, "outputs")
	if i < 0 {
		return st, syntax
	}
	on, headers, body, errText := cutTail(strings.TrimSpace(text[:i]))
	if errText != "" {
		return st, errText
	}
	out, outHeaders, outBody, errText := cutTail(text[i:])
	if errText != "" {
		return st, errText
	}
	in, to := mockOnRe.FindStringSubmatch(on), mockOutRe.FindStringSubmatch(out)
	if in == nil || to == nil {
		return st, syntax
	}
	st.Topic, st.Headers = strings.TrimSpace(in[1]), headers
	st.Reply = &Reply{Topic: strings.TrimSpace(to[1]), Headers: outHeaders}
	if st.Topic == st.Reply.Topic {
		return st, "a Kafka mock cannot answer on the topic it listens to"
	}
	if outBody == "" {
		return st, "publishing a Kafka message needs 'with {...}' after 'outputs to (topic)'"
	}
	var err error
	if body != "" {
		if st.Body, err = decodeJSON(body); err != nil {
			return st, "invalid JSON after 'with': " + err.Error()
		}
		st.HasBody = true
	}
	if st.Reply.Body, err = decodeJSON(outBody); err != nil {
		return st, "invalid JSON after 'with': " + err.Error()
	}
	return st, ""
}

// checkVars makes sure every variable has a line that captures it: the first Then that uses it or, for the
// reply of a Kafka mock, its own "on" part.
func checkVars(f *File, errAt func(int, string, ...any)) {
	action := func(st Step) {
		if st.Kind == KafkaMock {
			known := st.Vars()
			for _, v := range varsOf(st.Reply.Headers, st.Reply.Body) {
				if !slices.Contains(known, v) {
					errAt(st.Line, "$%s is not captured by the 'on' part of this mock", v)
				}
			}
			return
		}
		for _, v := range st.Vars() {
			errAt(st.Line, "$%s has no value here: variables are captured by Then lines", v)
		}
	}
	for _, st := range slices.Concat(f.BeforeFlow, f.BeforeScenario) {
		action(st)
	}
	for _, s := range f.Scenarios {
		for _, st := range s.Mocks {
			action(st)
		}
		if s.When != nil {
			action(*s.When)
		}
		var known []string
		for _, st := range s.Thens {
			for _, v := range st.Vars() {
				if st.Negated && !slices.Contains(known, v) {
					errAt(st.Line, "$%s is not captured by a Then above: 'Then not' only compares", v)
				}
			}
			for _, v := range st.filterVars() {
				if !slices.Contains(known, v) {
					errAt(st.Line, "$%s is not captured by a Then above: a filter only uses variables", v)
				}
			}
			if !st.Negated {
				known = append(known, st.Vars()...)
			}
		}
	}
}

// bracketDepth counts {[ minus }] outside JSON strings. Strings do not span lines in practice.
func bracketDepth(s string) int {
	depth, inStr, esc := 0, false, false
	for _, r := range s {
		switch {
		case esc:
			esc = false
		case r == '\\' && inStr:
			esc = true
		case r == '"':
			inStr = !inStr
		case inStr:
		case r == '{' || r == '[':
			depth++
		case r == '}' || r == ']':
			depth--
		}
	}
	return depth
}

func short(s string) string {
	if len(s) > 80 {
		return s[:77] + "..."
	}
	return s
}

// Participants are the services a file needs for real: every HTTP target and caller, and every Kafka publisher.
func (f *File) Participants() []string {
	var out []string
	add := func(s string) {
		if s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	visit := func(st Step) {
		switch st.Kind {
		case HTTPRequest:
			add(st.Service)
			if !st.Negated { // "not called" is observed through the proxy, even in front of a mock
				add(st.Target)
			}
		case HTTPResponds, MessageOutput, SQLExec, SQLQuery, MongoExec, MongoQuery, S3Output:
			add(st.Service) // a database only exists for real services
		}
	}
	for _, st := range f.BeforeFlow {
		visit(st)
	}
	for _, st := range f.BeforeScenario {
		visit(st)
	}
	for _, s := range f.Scenarios {
		if s.When != nil {
			visit(*s.When)
		}
		for _, st := range s.Thens {
			visit(st)
		}
	}
	return out
}

// Topics are the topics, queues or exchanges of a broker that the file publishes to, checks or mocks.
func (f *File) Topics(broker string) []string {
	var out []string
	add := func(t string) {
		if !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	visit := func(st Step) {
		switch st.Kind {
		case MessageInput, MessageOutput:
			if st.Broker == broker {
				add(st.Topic)
			}
		case KafkaMock:
			if broker == model.Kafka {
				add(st.Topic)
				add(st.Reply.Topic)
			}
		}
	}
	for _, st := range append(append([]Step{}, f.BeforeFlow...), f.BeforeScenario...) {
		visit(st)
	}
	for _, s := range f.Scenarios {
		for _, st := range s.Mocks {
			visit(st)
		}
		if s.When != nil {
			visit(*s.When)
		}
		for _, st := range s.Thens {
			visit(st)
		}
	}
	return out
}
