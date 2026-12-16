package flowyard

import (
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

const svc = `\[([A-Za-z0-9_.-]+)\]`

const sqlString = `("(?:[^"\\]|\\.)*")`

var (
	methods = []string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
	brokers = map[string]string{"KAFKA_MESSAGE": model.Kafka, "RABBITMQ": model.RabbitMQ, "SQS": model.SQS}
)

// form is a way to write an instruction. Its read puts in the step what the parts of the pattern have, and returns the
// JSON that comes after "with", if the instruction may have one.
type form struct {
	pattern *regexp.Regexp
	read    func(st *Step, m []string) (body string, err error)
}

// forms are all of them but the mocks of Kafka. The first one that matches is the one.
var forms = []form{
	{regexp.MustCompile(`(?s)^Mock\s+` + svc + `\s+\[HTTP\]\s+([A-Za-z]+)\s+(\S+)\s+responds\s+(\d{3})(?:\s+with\s+(.*))?$`), readHTTPMock},
	{regexp.MustCompile(`(?s)^Fault\s+` + svc + `\s+(?:responds\s+(\d{3})(?:\s+with\s+(.*))?|delays\s+(\S+)|is\s+(unreachable)|ends)$`), readFault},
	{regexp.MustCompile(`(?s)^Restart\s+` + svc + `(?:\s+with\s+env\s+(\{.*\}))?$`), readRestart},
	{regexp.MustCompile(`(?s)^\[REDIS\]\s+executes\s+` + sqlString + `(?:\s+with\s+(.*))?$`), readRedisExec},
	{regexp.MustCompile(`(?s)^(?:` + svc + `\s+)?\[REDIS\]\s+(no\s+)?key\s+` + sqlString + `((?:\s+never)?\s+expires.*?)?(?:\s+with\s+(.*))?$`), readRedisKey},
	{regexp.MustCompile(`(?s)^` + svc + `\s+\[METRICS\]\s+([A-Za-z_:][A-Za-z0-9_:.]*)\s*(\{[^}]*\})?\s+(increases\s+by|does\s+not\s+change|is\s+at\s+least|is\s+at\s+most|is)(?:\s+(\S+))?$`), readMetrics},
	{regexp.MustCompile(`(?s)^` + svc + `\s+\[HTTP\]\s+([A-Za-z]+)\s+(\S+)\s+responds\s+(\d{3})(?:\s+matching\s+` + sqlString + `)?(?:\s+with\s+(.*))?$`), readHTTPPoll},
	{regexp.MustCompile(`^\[(SQL|CRATE)\]\s+executes\s+from\s+"([^"\n]+)"\s+on\s+` + svc + `$`), readSQLFile},
	{regexp.MustCompile(`(?s)^\[(SQL|CRATE)\]\s+executes\s+` + sqlString + `\s+on\s+` + svc + `$`), readSQLExec},
	{regexp.MustCompile(`(?s)^` + svc + `\s+\[(SQL|CRATE)\]\s+query\s+` + sqlString + `(?:\s+with\s+(.*))?$`), readSQLQuery},
	{regexp.MustCompile(`(?s)^\[MONGO\]\s+executes\s+(\{.*\})\s+on\s+` + svc + `$`), readMongoExec},
	{mongoQuery, readMongoQuery},
	{regexp.MustCompile(`(?s)^` + svc + `\s+\[HTTP\]\s+responds\s+(\d{3})(?:\s+with\s+(.*))?$`), readHTTPResponds},
	{regexp.MustCompile(`(?s)^(?:` + svc + `\s+)?\[HTTP\]\s+([A-Za-z]+)\s+(\S+)\s+inputs\s+(invalid\s+)?` + svc + `(?:\s+with\s+(.*))?$`), readHTTPRequest},
	{regexp.MustCompile(`(?s)^(?:` + svc + `\s+)?\[S3\]\s+(inputs|outputs)\s+to\s+\(\s*([^/()\s]+)/([^()]+)\)(?:\s+with\s+(.*))?$`), readS3},
	{regexp.MustCompile(`(?s)^(?:` + svc + `\s+)?\[(KAFKA_MESSAGE|RABBITMQ|SQS)\]\s+(inputs|outputs)\s+(invalid\s+)?to\s+\(([^)]+)\)(?:\s+with\s+(.*))?$`), readMessage},
}

// mongoQuery is for what comes before "with": the filter may have that word in it.
var mongoQuery = regexp.MustCompile(`(?s)^` + svc + `\s+\[MONGO\]\s+query\s+\(([^)]+)\)(?:\s+(\{.*\}))?$`)

var (
	asVar = regexp.MustCompile(`\s+as\s+\$([A-Za-z_][A-Za-z0-9_]*)$`)
	times = regexp.MustCompile(`\s+(exactly|at\s+least|at\s+most)\s+(\d+)\s+times?$`)
)

// readTimes reads how many times something has to happen. It returns the text without that.
func readTimes(st *Step, head string) (string, error) {
	m := times.FindStringSubmatch(head)
	if m == nil {
		return head, nil
	}
	n, err := strconv.Atoi(m[2])
	if err != nil {
		return "", err
	}
	switch strings.Fields(m[1])[len(strings.Fields(m[1]))-1] {
	case "exactly":
		st.Min, st.Max = n, n
	case "least":
		if st.Min = n; n == 0 {
			return "", errors.New("'at least 0 times' is always true")
		}
	case "most":
		st.Min, st.Max = 0, n
	}
	return strings.TrimSuffix(head, m[0]), nil
}

var fromFile = regexp.MustCompile(`\s+from\s+"([^"\n]+)"$`)

// parseInstruction understands the instruction text (without When/Then). Its errors are for the user.
func parseInstruction(text string, role Role, line int) (Step, error) {
	if strings.HasPrefix(text, "Mock on ") {
		return parseKafkaMock(text, role, line)
	}
	st := Step{Line: line, Role: role, Min: 1, Max: -1}
	if m := asVar.FindStringSubmatch(text); m != nil && role == Expectation {
		st.As, text = m[1], strings.TrimSuffix(text, m[0])
	}
	if m := fromFile.FindStringSubmatch(text); m != nil {
		st.File, text = m[1], strings.TrimSuffix(text, m[0])
	}
	head, headers, with, err := cutTail(text)
	if err != nil {
		return st, err
	}
	if headers != nil {
		if strings.Contains(head, "[SQL]") || strings.Contains(head, "[CRATE]") || strings.Contains(head, "[MONGO]") {
			return st, errors.New("database instructions have no headers")
		}
		st.Headers = headers
		if m := fromFile.FindStringSubmatch(head); m != nil && st.File == "" { // in any order
			st.File, head = m[1], strings.TrimSuffix(head, m[0])
		}
	}
	what, err := readTimes(&st, head)
	if err != nil {
		return st, err
	}
	if headers != nil || what != head {
		if head, text = what, what; with != "" {
			text += " with " + with
		}
	}
	for _, f := range forms {
		of := text
		if f.pattern == mongoQuery {
			of = head
		}
		m := f.pattern.FindStringSubmatch(of)
		if m == nil {
			continue
		}
		body, err := f.read(&st, m[1:])
		if err != nil {
			return st, err
		}
		if f.pattern == mongoQuery {
			body = with
		}
		if strings.TrimSpace(body) != "" {
			if err := readBody(&st, body); err != nil {
				return st, err
			}
		}
		return st, checkFile(st)
	}
	return st, errors.New("cannot understand instruction: " + short(text) +
		" (expected [HTTP] ... inputs [svc], [svc] [HTTP] responds NNN, [KAFKA_MESSAGE] inputs|outputs to (topic), " +
		"[RABBITMQ] inputs|outputs to (exchange/routing.key) or (queue), [SQS] inputs|outputs to (queue), " +
		"Mock [svc] [HTTP] ... responds NNN, Mock on (topic) ... outputs to (topic), [SQL] executes \"...\" on [svc], [svc] [SQL] query \"...\" (or [CRATE] for both), " +
		"[MONGO] executes {...} on [svc], [svc] [MONGO] query (collection) {...}, " +
		"[S3] inputs to (bucket/key) or [svc] [S3] outputs to (bucket/key), " +
		"[REDIS] executes \"...\", [REDIS] key \"...\", [svc] [METRICS] name increases by N, [svc] [HTTP] GET /path responds NNN, " +
		"Fault [svc] responds NNN|delays 3s|is unreachable|ends, Restart [svc] with env {...})")
}

// takesJSON are the instructions whose JSON may be in a file.
var takesJSON = []Kind{HTTPRequest, HTTPResponds, HTTPPoll, HTTPMock, MessageInput, MessageOutput, SQLQuery, MongoQuery, RedisExec, RedisKey}

// checkFile says whether the file of a step, if it has one, can be there.
func checkFile(st Step) error {
	switch {
	case st.File == "" || st.Kind == S3Input:
		return nil
	case strings.HasPrefix(filepath.ToSlash(st.File), "/") || filepath.IsAbs(st.File):
		return errFileIsRelative
	case st.Script:
		return nil
	case !slices.Contains(takesJSON, st.Kind):
		return errors.New("this instruction has no 'from'")
	case st.HasBody:
		return errors.New("'with' or 'from', not both")
	}
	return nil
}

var errFileIsRelative = errors.New("the file of 'from' is relative to the folder of the .flowyard file")

// readRequest reads the method and path of an HTTP instruction.
func readRequest(st *Step, method, path string) error {
	st.Method, st.Path = strings.ToUpper(method), path
	if !slices.Contains(methods, st.Method) {
		return fmt.Errorf("unknown HTTP method '%s' (use %s)", method, strings.Join(methods, ", "))
	}
	if !strings.HasPrefix(path, "/") {
		return fmt.Errorf("HTTP path must start with '/': %s", path)
	}
	return nil
}

func readHTTPMock(st *Step, m []string) (string, error) {
	st.Kind, st.Service = HTTPMock, m[0]
	st.Status, _ = strconv.Atoi(m[3])
	if st.Role == Expectation {
		return "", errMockInThen
	}
	return m[4], readRequest(st, m[1], m[2])
}

func readHTTPResponds(st *Step, m []string) (string, error) {
	st.Kind, st.Service = HTTPResponds, m[0]
	st.Status, _ = strconv.Atoi(m[1])
	if st.Role == Action {
		return "", errors.New("'responds' is a check: use it with Then")
	}
	return m[2], nil
}

func readHTTPRequest(st *Step, m []string) (string, error) {
	st.Kind, st.Service, st.Invalid, st.Target = HTTPRequest, m[0], m[3] != "", m[4]
	if err := readRequest(st, m[1], m[2]); err != nil {
		return "", err
	}
	if st.Role == Action && st.Service != "" {
		return "", fmt.Errorf("an action is performed by Envyard; drop the caller [%s]", st.Service)
	}
	if st.Role == Expectation && st.Service == "" {
		return "", errors.New("a Then HTTP check needs the caller: Then [caller] [HTTP] METHOD /path inputs [target]")
	}
	if st.Role == Expectation && st.Invalid {
		return "", errInvalidCheck
	}
	return m[5], nil
}

func readSQLExec(st *Step, m []string) (_ string, err error) {
	st.Kind, st.Language, st.Service = SQLExec, infra.Language(m[0]), m[2]
	if st.SQL, err = strconv.Unquote(m[1]); err != nil {
		return "", fmt.Errorf("invalid SQL string: %w", err)
	}
	if st.Role == Expectation {
		return "", fmt.Errorf("'executes' is an action; to check the database use: Then [svc] [%s] query \"SELECT ...\" with [...]", st.Language)
	}
	return "", nil
}

func readSQLFile(st *Step, m []string) (string, error) {
	st.Kind, st.Language, st.File, st.Script, st.Service = SQLExec, infra.Language(m[0]), m[1], true, m[2]
	if st.Role == Expectation {
		return "", errors.New("'executes' is an action: it goes in a hook, a Given or a When")
	}
	return "", nil
}

func readSQLQuery(st *Step, m []string) (_ string, err error) {
	st.Kind, st.Service, st.Language = SQLQuery, m[0], infra.Language(m[1])
	if st.SQL, err = strconv.Unquote(m[2]); err != nil {
		return "", fmt.Errorf("invalid SQL string: %w", err)
	}
	if st.Role == Action {
		return "", fmt.Errorf("'query' is a check: use it with Then (to change data, use [%s] executes \"...\" on [svc])", st.Language)
	}
	return m[3], nil
}

func readMongoExec(st *Step, m []string) (string, error) {
	st.Kind, st.Document, st.Service = MongoExec, m[0], m[1]
	if st.Role == Expectation {
		return "", errors.New("'executes' is an action; to check the database use: Then [svc] [MONGO] query (collection) {filter} with [...]")
	}
	if _, err := decodeJSON(st.Document); err != nil {
		return "", fmt.Errorf("invalid JSON after 'executes': %w", err)
	}
	return "", nil
}

func readMongoQuery(st *Step, m []string) (string, error) {
	st.Kind, st.Service, st.Collection, st.Document = MongoQuery, m[0], strings.TrimSpace(m[1]), m[2]
	if st.Role == Action {
		return "", errors.New("'query' is a check: use it with Then (to change data, use [MONGO] executes {...} on [svc])")
	}
	if st.Document != "" {
		if _, err := decodeJSON(st.Document); err != nil {
			return "", fmt.Errorf("invalid JSON in the filter: %w", err)
		}
	}
	return "", nil
}

func readS3(st *Step, m []string) (string, error) {
	st.Service, st.Bucket, st.Key = m[0], m[2], strings.TrimSpace(m[3])
	body := m[4]
	if m[1] == "outputs" {
		st.Kind = S3Output
		switch {
		case st.Role == Action:
			return "", errors.New("'outputs' is a check: use it with Then (to write an object, use [S3] inputs to (bucket/key) with ...)")
		case st.Service == "":
			return "", errors.New("an S3 output check needs the service: Then [svc] [S3] outputs to (bucket/key)")
		case st.File != "":
			return "", errors.New("'from' is for writing objects; a check compares the content with 'with'")
		}
		return body, nil
	}
	st.Kind = S3Input
	empty := strings.TrimSpace(body) == ""
	switch {
	case st.Role == Expectation:
		return "", errors.New("a Then S3 check uses 'outputs': Then [svc] [S3] outputs to (bucket/key) with ...")
	case st.Service != "":
		return "", fmt.Errorf("an action is performed by Envyard; drop the service [%s]", st.Service)
	case st.File != "" && (path.IsAbs(filepath.ToSlash(st.File)) || filepath.IsAbs(st.File)):
		return "", errFileIsRelative
	case st.File != "" && !empty:
		return "", errors.New("an S3 object has one content: 'with' or 'from', not both")
	case st.File == "" && empty:
		return "", errors.New("writing an S3 object needs its content: with {...}, with \"text\" or from \"file\"")
	case strings.Contains(st.Key, "*"):
		return "", errors.New("the key of an object to write cannot have *")
	}
	return body, nil
}

func readMessage(st *Step, m []string) (string, error) {
	st.Service, st.Broker, st.Invalid, st.Topic = m[0], brokers[m[1]], m[3] != "", strings.TrimSpace(m[4])
	tag, body := "["+m[1]+"]", m[5]
	if m[2] == "inputs" {
		st.Kind = MessageInput
		switch {
		case st.Role == Expectation:
			return "", fmt.Errorf("a Then message check uses 'outputs': Then [svc] %s outputs to (%s) with {...}", tag, st.Topic)
		case st.Service != "":
			return "", fmt.Errorf("an action is performed by Envyard; drop the publisher [%s]", st.Service)
		case strings.TrimSpace(body) == "" && st.File == "":
			return "", errors.New("publishing a message needs 'with {...}'")
		}
	} else {
		st.Kind = MessageOutput
		switch {
		case st.Role == Action:
			return "", fmt.Errorf("'outputs' is a check: use it with Then (to publish, use %s inputs to (%s))", tag, st.Topic)
		case st.Service == "":
			return "", fmt.Errorf("a message check needs the publisher: Then [svc] %s outputs to (%s)", tag, st.Topic)
		case st.Invalid:
			return "", errInvalidCheck
		}
	}
	if strings.Contains(st.Topic, "*") && (st.Kind == MessageInput || st.Broker != model.RabbitMQ) {
		return "", errors.New("only a [RABBITMQ] check can have * in its name")
	}
	return body, nil
}

var errInvalidCheck = errors.New("'invalid' is for what Envyard sends: a check is about what a service does")

var errMockInThen = errors.New("Mock sets up a stub: write it before the When, without Then")

var (
	mockOnRe  = regexp.MustCompile(`^Mock\s+on\s+\(([^)]+)\)$`)
	mockOutRe = regexp.MustCompile(`^outputs\s+to\s+\(([^)]+)\)$`)
)

// parseKafkaMock understands Mock on (topic) [headers] [with] outputs to (topic) [headers] with.
func parseKafkaMock(text string, role Role, line int) (Step, error) {
	syntax := errors.New("a Kafka mock is: Mock on (topic) with {...} outputs to (topic) with {...}")
	st := Step{Line: line, Role: role, Kind: KafkaMock, Min: 1, Max: -1}
	if role == Expectation {
		return st, errMockInThen
	}
	i := firstWord(text, "outputs")
	if i < 0 {
		return st, syntax
	}
	on, headers, body, err := cutTail(strings.TrimSpace(text[:i]))
	if err != nil {
		return st, err
	}
	out, outHeaders, outBody, err := cutTail(text[i:])
	if err != nil {
		return st, err
	}
	in, to := mockOnRe.FindStringSubmatch(on), mockOutRe.FindStringSubmatch(out)
	if in == nil || to == nil {
		return st, syntax
	}
	st.Topic, st.Headers = strings.TrimSpace(in[1]), headers
	st.Reply = &Reply{Topic: strings.TrimSpace(to[1]), Headers: outHeaders}
	if st.Topic == st.Reply.Topic {
		return st, errors.New("a Kafka mock cannot answer on the topic it listens to")
	}
	if outBody == "" {
		return st, errors.New("publishing a Kafka message needs 'with {...}' after 'outputs to (topic)'")
	}
	if body != "" {
		if st.Body, err = decodeJSON(body); err != nil {
			return st, fmt.Errorf("invalid JSON after 'with': %w", err)
		}
		st.HasBody = true
	}
	if st.Reply.Body, err = decodeJSON(outBody); err != nil {
		return st, fmt.Errorf("invalid JSON after 'with': %w", err)
	}
	return st, nil
}
