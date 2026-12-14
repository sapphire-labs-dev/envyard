package flowyard

import (
	"fmt"
	"slices"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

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
