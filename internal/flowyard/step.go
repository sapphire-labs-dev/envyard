package flowyard

import (
	"encoding/base64"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

// DefaultTimeout for each Then when no @timeout is given.
const DefaultTimeout = 10 * time.Second

// DefaultSettle is how long negative checks (Then not ...) watch after the trigger, at most: without @settle they stop
// as soon as the services are idle.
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
	HTTPPoll                  // [svc] [HTTP] GET path responds status with json: Envyard asks until it matches
	RedisExec                 // [REDIS] executes "command" with value
	RedisKey                  // [svc] [REDIS] key "pattern" expires in 1h with value; [REDIS] no key "pattern"
	Metrics                   // [svc] [METRICS] name{label="x"} increases by 1
	Fault                     // Fault [svc] responds status, delays 3s or is unreachable
	Restart                   // Restart [svc] with env {...}
)

// Headers may come before the json of every HTTP and Kafka instruction: headers {...} with {...}

// unknown is a line that could not be read.
const unknown Kind = -1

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
	File       string // S3Input: the content, instead of Body. Of the others, what it has is in Body or SQL already
	Script     bool   // SQLExec: the statements of a file
	Negated    bool   // Then not ...
	Still      bool   // Then still ...: it has to be so until the flow is over
	Invalid    bool   // an action that breaks the contract on purpose
	Raw        bool   // Body is a text with the bytes to send, as they are (see RawBytes)
	// Min and Max are how many times it has to happen; Max < 0: there is no limit.
	Min, Max int
	HasBody  bool
	Body     any // decoded JSON (numbers as json.Number)
	// From is the variable that has the body of an action. Body, if any, goes over it, and then the fields of Without
	// (a.b) are taken away.
	From    string
	Without []string
	Headers map[string]string
	Reply   *Reply // KafkaMock: what it publishes when a message matches
	// As is the variable that keeps all that a check found.
	As string
	// Uses are the variables inside the texts of the step: its path, SQL, key... A line above captures them.
	Uses []string

	Pattern *regexp.Regexp // HTTPPoll: what the response has to have
	Args    []string       // RedisExec: the command
	RedisKeys
	Metric
	Failure
}

// RedisKeys is what a RedisKey looks for: a key, or a pattern with *, ? or [.
type RedisKeys struct {
	RedisKey string
	Absent   bool // no key ...
	Expiry   Expiry
}

// Expiry is when a key has to end.
type Expiry struct {
	Checked bool
	Never   bool
	In      time.Duration
	Within  time.Duration // more or less
}

// Metric is what a Metrics step looks at: the sum of the series with a name and these labels.
type Metric struct {
	MetricName string
	Labels     map[string]string
	Change     Change
	Value      float64
}

// Change is how a metric is compared.
type Change int

// Changes: the first two are since the trigger.
const (
	IncreasesBy Change = iota
	DoesNotChange
	Is
	IsAtLeast
	IsAtMost
)

// Failure is what a Fault does to every call. With a Status, the service answers it.
type Failure struct {
	Delay       time.Duration
	Unreachable bool
	Ends        bool // none any more: the service is back
}

// Reply is the message a KafkaMock publishes. It may use the variables its own "on" part captures.
type Reply struct {
	Topic   string
	Headers map[string]string
	Body    any
}

// RawBytes are those that a Raw step sends: its text or, after "base64:", what it encodes.
func (st Step) RawBytes() ([]byte, error) {
	text, _ := st.Body.(string)
	if encoded, ok := strings.CutPrefix(text, "base64:"); ok {
		return base64.StdEncoding.DecodeString(encoded)
	}
	return []byte(text), nil
}

// Vars are the variables ($name) that the step uses or captures, without those of the reply.
func (st Step) Vars() []string {
	names := slices.Concat(varsOf(st.Headers, st.Body), st.filterVars(), st.Uses)
	for _, v := range []string{st.From, st.As} {
		if v != "" {
			names = append(names, v)
		}
	}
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

// IsMock says whether the step is a Mock or Fault line: they are in place, all of them, before anything runs.
func (st Step) IsMock() bool {
	return st.Kind == HTTPMock || st.Kind == KafkaMock || st.Kind == Fault
}

// Tag is @name or @name('arg').
type Tag struct {
	Name string
	Arg  string
	Line int
}

// Stage is a trigger plus its checks, which only look at what happened after it.
type Stage struct {
	// Setup is what comes before the When: mocks and faults, which last until the end of the scenario, and Given,
	// Restart and Wait until lines.
	Setup []Step
	When  *Step
	Thens []Step
}

// Scenario is one or more stages, one after the other.
type Scenario struct {
	Name    string
	Line    int
	Row     int // the line of its row in Examples; 0: it has none
	Tags    []Tag
	Stages  []Stage
	Timeout time.Duration
	Settle  time.Duration // how long negative checks watch
	// Fixed says that Settle was chosen: the checks watch for all of it.
	Fixed   bool
	Reset   bool     // @reset: clean databases, Redis and Kafka lag before the scenario
	Depends []string // scenarios of the file that have to pass before
	Errors  []string // what is wrong with it: it cannot run
}

// Steps are all the lines of the scenario, in order.
func (s *Scenario) Steps() []*Step {
	var out []*Step
	for i := range s.Stages {
		st := &s.Stages[i]
		out = append(out, pointers(st.Setup)...)
		if st.When != nil {
			out = append(out, st.When)
		}
		out = append(out, pointers(st.Thens)...)
	}
	return out
}

func pointers(steps []Step) []*Step {
	out := make([]*Step, len(steps))
	for i := range steps {
		out[i] = &steps[i]
	}
	return out
}

// File is a parsed .flowyard file.
type File struct {
	Path           string
	Flow           string
	Tags           []Tag
	Timeout        time.Duration
	Settle         time.Duration
	Fixed          bool // see Scenario.Fixed
	Reset          bool
	ResetFlow      bool // @reset('flow'): once, before the first scenario
	BeforeFlow     []Step
	BeforeScenario []Step
	Scenarios      []Scenario
	Errors         []string // what is wrong outside of the scenarios: none of them can run
}

// Diagnostic is an error or warning at a file position.
type Diagnostic struct {
	File    string
	Line    int
	Warning bool
	Msg     string

	row int // line of the row of Examples that has it; 0: none
}

// String formats the diagnostic like a compiler message: file:line: level: message.
func (d Diagnostic) String() string {
	level := "error"
	if d.Warning {
		level = "warning"
	}
	return fmt.Sprintf("%s:%d: %s: %s", d.File, d.Line, level, d.Msg)
}
