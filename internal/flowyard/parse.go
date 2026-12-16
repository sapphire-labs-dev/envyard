// Package flowyard reads .flowyard scenario files and checks them against the catalog and contracts.
package flowyard

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Extension of scenario files.
const Extension = ".flowyard"

var (
	tagRe     = regexp.MustCompile(`@([A-Za-z_][\w-]*)(?:\(\s*'([^']*)'\s*\))?`)
	tagLineRe = regexp.MustCompile(`^(@[A-Za-z_][\w-]*(\(\s*'[^']*'\s*\))?\s*)+(#.*)?$`)
	flowName  = regexp.MustCompile(`^[\pL\pN][\pL\pN ._-]{0,99}$`)
)

// ParseFile reads and parses a file.
func ParseFile(path string) (*File, []Diagnostic) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, []Diagnostic{{File: path, Line: 0, Msg: err.Error()}}
	}
	return Parse(path, string(data))
}

// Parse parses the content of a .flowyard file. It keeps going after errors to report as many as possible.
func Parse(file, content string) (*File, []Diagnostic) {
	p := &parser{f: &File{Path: file}}
	p.lines(p.expand(strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")))
	p.endScenario()
	p.releaseTags()
	p.fileTags()
	p.scenarioTags()
	checkVars(p)
	p.dependencies()
	if len(p.f.Scenarios) == 0 {
		p.errAt(1, "the file has no Scenario")
	}
	return p.f, distinct(p.diags)
}

// distinct leaves one of each. What more than one row of a table has is of the whole scenario.
func distinct(diags []Diagnostic) []Diagnostic {
	var out []Diagnostic
	for _, d := range diags {
		i := slices.IndexFunc(out, func(o Diagnostic) bool { return o.Line == d.Line && o.Warning == d.Warning && o.Msg == d.Msg })
		switch {
		case i < 0:
			out = append(out, d)
		case out[i].row != d.row:
			out[i].row = 0
		}
	}
	return out
}

type section int

const (
	secHeader section = iota
	secBeforeFlow
	secBeforeScenario
	secScenario
)

// parser is how far a file was read.
type parser struct {
	f     *File
	diags []Diagnostic
	sec   section
	tags  []Tag     // waiting for the next Scenario (or the file, if none came yet)
	cur   *Scenario // not in the file yet
}

func (p *parser) errAt(line int, format string, a ...any) {
	p.diags = append(p.diags, Diagnostic{File: p.f.Path, Line: line, row: p.row(), Msg: fmt.Sprintf(format, a...)})
}

func (p *parser) warnAt(line int, format string, a ...any) {
	p.diags = append(p.diags, Diagnostic{File: p.f.Path, Line: line, row: p.row(), Warning: true, Msg: fmt.Sprintf(format, a...)})
}

// row is the one of the scenario that is being read.
func (p *parser) row() int {
	if p.cur == nil {
		return 0
	}
	return p.cur.Row
}

func (p *parser) lines(lines []source) {
	for i := 0; i < len(lines); i++ {
		line, text := lines[i].line, strings.TrimSpace(lines[i].text)
		switch {
		case strings.HasPrefix(text, "#"):
		case text == "":
			p.releaseTags()
		case tagLineRe.MatchString(text):
			for _, m := range tagRe.FindAllStringSubmatch(strings.TrimSuffix(text, tagLineRe.FindStringSubmatch(text)[3]), -1) {
				p.tags = append(p.tags, Tag{Name: m[1], Arg: m[2], Line: line})
			}
		case text == "Before Flow:":
			p.hooks(line, secBeforeFlow, "'Before Flow:' must come once, before 'Before Scenario:' and the scenarios")
		case text == "Before Scenario:":
			p.hooks(line, secBeforeScenario, "'Before Scenario:' must come once, before the scenarios")
		case strings.HasPrefix(text, "Scenario:"):
			p.scenario(lines[i], strings.TrimSpace(strings.TrimPrefix(text, "Scenario:")))
		default:
			i += p.instruction(line, text, lines[i+1:])
		}
	}
}

// endScenario puts the scenario that was being read in the file.
func (p *parser) endScenario() {
	if p.cur == nil {
		return
	}
	if len(p.cur.Stages) == 0 || p.cur.Stages[0].When == nil {
		p.errAt(p.cur.Line, "scenario '%s' has no When", p.cur.Name)
	} else if last := p.cur.Stages[len(p.cur.Stages)-1]; last.When == nil {
		p.errAt(last.Setup[0].Line, "this line comes after the last When: it would do nothing")
	}
	p.f.Scenarios = append(p.f.Scenarios, *p.cur)
	p.cur = nil
}

// releaseTags is for what comes after tags and is not a scenario. A tag group (consecutive tag lines) directly above
// "Scenario:" belongs to that scenario; one in the header followed by anything else (blank line, hook), to the file.
func (p *parser) releaseTags() {
	if len(p.tags) == 0 {
		return
	}
	if p.sec == secHeader {
		p.f.Tags = append(p.f.Tags, p.tags...)
	} else {
		p.errAt(p.tags[0].Line, "tag @%s must be directly above a 'Scenario:' line", p.tags[0].Name)
	}
	p.tags = nil
}

// hooks starts a 'Before ...:' block.
func (p *parser) hooks(line int, sec section, late string) {
	p.endScenario()
	p.releaseTags()
	if p.sec >= sec {
		p.errAt(line, "%s", late)
	}
	p.sec = sec
}

func (p *parser) scenario(from source, name string) {
	line := from.line
	p.endScenario()
	p.sec = secScenario
	if name == "" {
		p.errAt(line, "scenario name is empty")
	}
	for _, s := range p.f.Scenarios {
		if s.Name == name && from.row > 0 && s.Line == line {
			p.errAt(from.row, "two rows make the same scenario name '%s'", name)
		} else if s.Name == name {
			p.errAt(line, "duplicate scenario name '%s' (first at line %d)", name, s.Line)
		}
	}
	p.cur = &Scenario{Name: name, Line: line, Row: from.row, Tags: p.tags}
	p.tags = nil
}

// instruction reads one that starts in this line, maybe with a keyword, and says how many of the next ones it takes
// (its JSON may span lines).
func (p *parser) instruction(line int, text string, next []source) int {
	keyword, instr := "", text
	for _, kw := range []string{"When", "Then", "Given", waitUntil} {
		if strings.HasPrefix(text, kw+" ") {
			keyword, instr = kw, strings.TrimSpace(text[len(kw):])
		}
	}
	instr, more := joinJSON(instr, next)
	p.releaseTags()

	add, role, err := p.place(keyword, text)
	if err != nil {
		p.errAt(line, "%v", err)
		return more
	}
	asWritten := strings.TrimSpace(keyword + " " + instr)
	negated, still := false, false
	if keyword == "Then" {
		if after, ok := strings.CutPrefix(instr, "not "); ok {
			negated, instr = true, strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(instr, "still "); ok {
			still, instr = true, strings.TrimSpace(after)
		}
	}
	st, err := parseInstruction(instr, role, line)
	if err == nil {
		err = fits(&st, keyword, negated, p.sec)
	}
	if err == nil && still {
		err = lasts(&st)
	}
	if err != nil {
		p.errAt(line, "%v", err)
		add(Step{Kind: unknown, Line: line, Role: role, Min: 1, Max: -1}) // the lines that follow are not wrong because of it
		return more
	}
	if st.File != "" {
		st.File = filepath.Join(filepath.Dir(p.f.Path), st.File)
		if err := st.load(); err != nil {
			p.errAt(line, "%v", err)
		}
	}
	st.Text = asWritten
	add(st)
	return more
}

// waitUntil starts a check that is done before the When, until it passes.
const waitUntil = "Wait until"

// fits says whether an instruction can be where it is, and how many times it has to happen there.
func fits(st *Step, keyword string, negated bool, sec section) error {
	counts := st.Kind == HTTPRequest || st.Kind == MessageOutput || st.Kind == S3Output
	limited := st.Min != 1 || st.Max >= 0
	switch {
	case negated && !counts && (st.Kind != RedisKey || st.Absent):
		return errors.New("'Then not' works with HTTP calls, Kafka outputs, S3 outputs and Redis keys only")
	case negated && limited:
		return errors.New("'Then not' already says how many times: none")
	case !counts && limited && st.Kind != Metrics:
		return errors.New("'exactly', 'at least' and 'at most' are for the calls, messages and objects of a Then")
	case negated && st.As != "":
		return errors.New("'Then not' has nothing to keep in a variable")
	case keyword == waitUntil && (counts || st.Kind == HTTPResponds):
		return errors.New("'Wait until' looks at what is there now: a database, a Redis key, a metric or an HTTP GET; calls and messages are checked after a When")
	case keyword == waitUntil && st.Kind == Metrics && limited:
		return errors.New("a metric changes after a When; here, use 'is', 'is at least' or 'is at most'")
	case keyword != "" && (st.Kind == Restart || st.IsMock()):
		return fmt.Errorf("Mock, Fault and Restart go by themselves, without '%s'", keyword)
	case st.Kind == Restart && sec != secScenario:
		return errors.New("Restart is for a scenario, not for the hooks")
	}
	if st.Negated = negated; negated {
		st.Min, st.Max = 0, 0
	}
	return nil
}

// lasts makes a check one that has to be true until the flow is over.
func lasts(st *Step) error {
	switch st.Kind {
	case RedisKey, SQLQuery, MongoQuery, HTTPPoll:
	default:
		return errors.New("'Then still' looks at what is there: a database, a Redis key or an HTTP GET; for calls and messages, use 'exactly 1 times'")
	}
	if st.As != "" {
		return errors.New("'Then still' has nothing to keep in a variable")
	}
	st.Still = true
	return nil
}

// maxFile is the biggest file that a line can have with 'from', but for S3.
const maxFile = 5 << 20

// load reads the JSON or the SQL of the file of a step. What goes to S3 is read when it is sent.
func (st *Step) load() error {
	if st.Kind == S3Input {
		return nil
	}
	if info, err := os.Stat(st.File); err != nil || info.IsDir() {
		return fmt.Errorf("file not found: %s", st.File)
	} else if info.Size() > maxFile {
		return fmt.Errorf("%s has %d MB: the limit is %d MB", st.File, info.Size()>>20, maxFile>>20)
	}
	b, err := os.ReadFile(st.File)
	if err != nil {
		return err
	}
	text := strings.TrimPrefix(string(b), "\ufeff")
	if st.Script {
		st.SQL = text
		return nil
	}
	if st.Body, err = decodeJSON(text); err != nil {
		return fmt.Errorf("%s is not JSON: %w", st.File, err)
	}
	st.HasBody = true
	return nil
}

// alone are the instructions that have no keyword in a scenario.
var alone = []string{"Mock ", "Fault ", "Restart "}

// place says where an instruction goes, and its role there. The text is its first line.
func (p *parser) place(keyword, text string) (add func(Step), role Role, err error) {
	to := func(steps *[]Step) func(Step) { return func(st Step) { *steps = append(*steps, st) } }
	if keyword == waitUntil {
		role = Expectation
	}
	if p.sec == secBeforeFlow || p.sec == secBeforeScenario {
		if keyword != "" && keyword != waitUntil {
			return nil, 0, fmt.Errorf("hooks take actions without Given/When/Then: %s", short(text))
		}
		if p.sec == secBeforeFlow {
			return to(&p.f.BeforeFlow), role, nil
		}
		return to(&p.f.BeforeScenario), role, nil
	}
	if p.sec == secHeader {
		return nil, 0, fmt.Errorf("unexpected line before any 'Before ...:' or 'Scenario:' block: %s", short(text))
	}
	s := p.cur
	if len(s.Stages) == 0 {
		s.Stages = []Stage{{}}
	}
	now := &s.Stages[len(s.Stages)-1]
	if keyword == "Then" {
		if now.When == nil {
			return nil, 0, errors.New("a Then needs a When above it")
		}
		return to(&now.Thens), Expectation, nil
	}
	if keyword == "" && !slices.ContainsFunc(alone, func(a string) bool { return strings.HasPrefix(text, a) }) {
		return nil, 0, fmt.Errorf("expected 'Given ...', 'When ...', 'Then ...', 'Wait until ...', 'Mock ...', 'Fault ...' or 'Restart ...' inside a scenario: %s", short(text))
	}
	if now.When != nil {
		if len(now.Thens) == 0 && keyword == "When" {
			return nil, 0, errors.New("the When above has no Then: check something before the next When, or write Given for what only has to be done")
		}
		if len(now.Thens) == 0 {
			return nil, 0, errors.New("this line comes before the When (it must be in place when the trigger runs) or, for the next When, after the Then lines")
		}
		s.Stages = append(s.Stages, Stage{})
		now = &s.Stages[len(s.Stages)-1]
	}
	if keyword == "When" {
		return func(st Step) { now.When = &st }, Action, nil
	}
	return to(&now.Setup), role, nil
}

// fileTags applies the tags at the top of the file.
func (p *parser) fileTags() {
	f := p.f
	var flows []Tag
	for _, t := range f.Tags {
		switch t.Name {
		case "flow":
			flows = append(flows, t)
		case "timeout":
			f.Timeout = p.duration(t)
		case "settle":
			f.Settle, f.Fixed = p.settle(t), true
		case "reset":
			f.Reset, f.ResetFlow = t.Arg == "", t.Arg == "flow"
			if !f.Reset && !f.ResetFlow {
				p.errAt(t.Line, "@reset('%s'): use @reset, before every scenario, or @reset('flow'), once", t.Arg)
			}
		default:
			p.errAt(t.Line, "unknown file tag @%s (supported: @flow, @timeout, @settle, @reset)", t.Name)
		}
	}
	switch {
	case len(flows) == 0:
		p.errAt(1, "missing @flow('name') at the top of the file")
	case len(flows) > 1:
		p.errAt(flows[1].Line, "only one @flow per file")
	case strings.TrimSpace(flows[0].Arg) == "":
		p.errAt(flows[0].Line, "@flow needs a name: @flow('checkout')")
	default:
		f.Flow = strings.TrimSpace(flows[0].Arg)
		if !flowName.MatchString(f.Flow) { // it also names a folder
			p.errAt(flows[0].Line, "invalid flow name '%s' (letters, digits, spaces, '.', '_' and '-', starting with a letter or digit)", f.Flow)
		}
	}
	f.Timeout = cmp.Or(f.Timeout, DefaultTimeout)
	if !f.Fixed {
		f.Settle = DefaultSettle
	}
}

// scenarioTags applies the tags of each scenario over those of the file.
func (p *parser) scenarioTags() {
	for i := range p.f.Scenarios {
		s := &p.f.Scenarios[i]
		s.Timeout, s.Settle, s.Fixed, s.Reset = p.f.Timeout, p.f.Settle, p.f.Fixed, p.f.Reset
		for _, t := range s.Tags {
			switch t.Name {
			case "timeout":
				s.Timeout = p.duration(t)
			case "settle":
				s.Settle, s.Fixed = p.settle(t), true
			case "reset":
				if s.Reset = true; t.Arg != "" {
					p.errAt(t.Line, "@reset('%s') belongs at the top of the file", t.Arg)
				}
			case "depends":
				s.Depends = append(s.Depends, t.Arg)
			case "flow":
				p.errAt(t.Line, "@flow belongs at the top of the file, not on a scenario")
			default:
				p.errAt(t.Line, "unknown scenario tag @%s (supported: @timeout, @settle, @reset, @depends)", t.Name)
			}
		}
	}
}

func (p *parser) duration(t Tag) time.Duration {
	d, err := time.ParseDuration(t.Arg)
	if err != nil || d <= 0 {
		p.errAt(t.Line, "@%s('%s'): expected a duration like '15s' or '1m'", t.Name, t.Arg)
		return 0
	}
	return d
}

// settle is a duration that may be 0: the checks that came true show that the flow is over.
func (p *parser) settle(t Tag) time.Duration {
	if d, err := time.ParseDuration(t.Arg); err == nil && d == 0 {
		return 0
	}
	return p.duration(t)
}

// dependencies checks the names of @depends.
func (p *parser) dependencies() {
	above := map[string]bool{}
	for _, s := range p.f.Scenarios {
		for _, d := range s.Depends {
			if !above[d] {
				p.errAt(s.Line, "@depends('%s'): there is no scenario with this name above, in this file", d)
			}
		}
		above[s.Name] = true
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
