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

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Extension of scenario files.
const Extension = ".flowyard"

var (
	tagRe     = regexp.MustCompile(`@([A-Za-z_][\w-]*)(?:\(\s*'([^']*)'\s*\))?`)
	tagLineRe = regexp.MustCompile(`^(@[A-Za-z_][\w-]*(\(\s*'[^']*'\s*\))?\s*)+$`)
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
	p.lines(strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n"))
	p.endScenario()
	p.releaseTags()
	p.fileTags()
	p.scenarioTags()
	checkVars(p.f, p.errAt)
	if len(p.f.Scenarios) == 0 {
		p.errAt(1, "the file has no Scenario")
	}
	return p.f, p.diags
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
	p.diags = append(p.diags, Diagnostic{File: p.f.Path, Line: line, Msg: fmt.Sprintf(format, a...)})
}

func (p *parser) lines(lines []string) {
	for i := 0; i < len(lines); i++ {
		line, text := i+1, strings.TrimSpace(lines[i])
		switch {
		case strings.HasPrefix(text, "#"):
		case text == "":
			p.releaseTags()
		case tagLineRe.MatchString(text):
			for _, m := range tagRe.FindAllStringSubmatch(text, -1) {
				p.tags = append(p.tags, Tag{Name: m[1], Arg: m[2], Line: line})
			}
		case text == "Before Flow:":
			p.hooks(line, secBeforeFlow, "'Before Flow:' must come once, before 'Before Scenario:' and the scenarios")
		case text == "Before Scenario:":
			p.hooks(line, secBeforeScenario, "'Before Scenario:' must come once, before the scenarios")
		case strings.HasPrefix(text, "Scenario:"):
			p.scenario(line, strings.TrimSpace(strings.TrimPrefix(text, "Scenario:")))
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
	if p.cur.When == nil {
		p.errAt(p.cur.Line, "scenario '%s' has no When", p.cur.Name)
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

func (p *parser) scenario(line int, name string) {
	p.endScenario()
	p.sec = secScenario
	if name == "" {
		p.errAt(line, "scenario name is empty")
	}
	for _, s := range p.f.Scenarios {
		if s.Name == name {
			p.errAt(line, "duplicate scenario name '%s' (first at line %d)", name, s.Line)
		}
	}
	p.cur = &Scenario{Name: name, Line: line, Tags: p.tags}
	p.tags = nil
}

// instruction reads one that starts in this line, maybe with a keyword, and says how many of the next ones it takes
// (its JSON may span lines).
func (p *parser) instruction(line int, text string, next []string) int {
	keyword, instr := "", text
	for _, kw := range []string{"When", "Then"} {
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
	negated := false
	if role == Expectation {
		if after, ok := strings.CutPrefix(instr, "not "); ok {
			negated, instr = true, strings.TrimSpace(after)
		}
	}
	st, err := parseInstruction(instr, role, line)
	if err == nil && negated && st.Kind != HTTPRequest && st.Kind != MessageOutput && st.Kind != S3Output {
		err = errors.New("'Then not' works with HTTP calls, Kafka outputs and S3 outputs only")
	}
	if err != nil {
		p.errAt(line, "%v", err)
		return more
	}
	if st.File != "" {
		st.File = filepath.Join(filepath.Dir(p.f.Path), st.File)
	}
	st.Text, st.Negated = asWritten, negated
	add(st)
	return more
}

// place says where an instruction goes, and its role there. The text is its first line.
func (p *parser) place(keyword, text string) (add func(Step), role Role, err error) {
	to := func(steps *[]Step) func(Step) { return func(st Step) { *steps = append(*steps, st) } }
	if p.sec == secBeforeFlow || p.sec == secBeforeScenario {
		if keyword != "" {
			return nil, 0, fmt.Errorf("hooks take actions without When/Then: %s", short(text))
		}
		if p.sec == secBeforeFlow {
			return to(&p.f.BeforeFlow), Action, nil
		}
		return to(&p.f.BeforeScenario), Action, nil
	}
	s := p.cur
	switch {
	case p.sec == secHeader:
		return nil, 0, fmt.Errorf("unexpected line before any 'Before ...:' or 'Scenario:' block: %s", short(text))
	case keyword == "Then":
		return to(&s.Thens), Expectation, nil
	case keyword == "When" && s.When != nil:
		return nil, 0, fmt.Errorf("scenario '%s' already has a When (line %d); a scenario has exactly one trigger", s.Name, s.When.Line)
	case keyword == "When" && len(s.Thens) > 0:
		return nil, 0, errors.New("When must be the first line of the scenario")
	case keyword == "When":
		return func(st Step) { s.When = &st }, Action, nil
	case !strings.HasPrefix(text, "Mock "):
		return nil, 0, fmt.Errorf("expected 'When ...', 'Then ...' or 'Mock ...' inside a scenario: %s", short(text))
	case s.When != nil:
		return nil, 0, errors.New("Mock lines come before the When (they must be in place when the trigger runs)")
	}
	return to(&s.Mocks), Action, nil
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
			f.Settle = p.duration(t)
		case "reset":
			f.Reset = true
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
	f.Settle = cmp.Or(f.Settle, DefaultSettle)
}

// scenarioTags applies the tags of each scenario over those of the file.
func (p *parser) scenarioTags() {
	for i := range p.f.Scenarios {
		s := &p.f.Scenarios[i]
		s.Timeout, s.Settle, s.Reset = p.f.Timeout, p.f.Settle, p.f.Reset
		for _, t := range s.Tags {
			switch t.Name {
			case "timeout":
				s.Timeout = p.duration(t)
			case "settle":
				s.Settle = p.duration(t)
			case "reset":
				s.Reset = true
			case "flow":
				p.errAt(t.Line, "@flow belongs at the top of the file, not on a scenario")
			default:
				p.errAt(t.Line, "unknown scenario tag @%s (supported: @timeout, @settle, @reset)", t.Name)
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
