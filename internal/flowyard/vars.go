package flowyard

import (
	"regexp"
	"slices"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

// A variable inside a text is ${name}. In a path or in a Redis key, $name is enough.
var (
	braced = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)
	bare   = regexp.MustCompile(`\$([A-Za-z_][A-Za-z0-9_]*)`)
)

// textKind is what a text with variables inside is.
type textKind int

const (
	plainText textKind = iota
	keyText            // $name is enough
	pathText           // the same, and the values are escaped
	sqlText
	jsonText
)

// texts changes each text of a step that may have variables inside.
func (st *Step) texts(change func(text string, kind textKind) string) {
	st.Path = change(st.Path, pathText)
	st.RedisKey = change(st.RedisKey, keyText)
	st.Key = change(st.Key, keyText)
	st.Args = slices.Clone(st.Args)
	for i := range st.Args {
		st.Args[i] = change(st.Args[i], keyText)
	}
	st.SQL = change(st.SQL, sqlText)
	st.Document = change(st.Document, jsonText)
	st.Body = walk(st.Body, func(s string) string { return change(s, plainText) })
	if len(st.Headers) > 0 {
		headers := map[string]string{}
		for k, v := range st.Headers {
			headers[k] = change(v, plainText)
		}
		st.Headers = headers
	}
}

// walk changes the strings of a JSON value.
func walk(v any, change func(string) string) any {
	switch t := v.(type) {
	case string:
		return change(t)
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = walk(e, change)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = walk(e, change)
		}
		return out
	}
	return v
}

// checkVars makes sure every variable has a line above that captures it, and fills Uses. Who captures one is the first
// check that has it or, for the reply of a Kafka mock, its own "on" part.
func checkVars(p *parser) {
	var flow []string
	for i := range p.f.BeforeFlow {
		flow = p.vars(&p.f.BeforeFlow[i], flow)
	}
	before := slices.Clone(flow)
	for i := range p.f.BeforeScenario {
		before = p.vars(&p.f.BeforeScenario[i], before)
	}
	for i := range p.f.Scenarios {
		known := slices.Clone(before)
		for _, st := range p.f.Scenarios[i].Steps() {
			known = p.vars(st, known)
		}
	}
}

// vars checks the variables of a line and returns those that have a value after it.
func (p *parser) vars(st *Step, known []string) []string {
	has := func(name string) bool { return slices.Contains(known, name) }
	st.Uses = nil
	st.texts(func(text string, kind textKind) string {
		found := braced.FindAllStringSubmatch(text, -1)
		path, _, _ := strings.Cut(text, "?") // the names of a query may start with $
		if kind == keyText || kind == pathText {
			found = append(found, bare.FindAllStringSubmatch(text, -1)...)
		}
		for _, m := range found {
			if has(m[1]) {
				st.Uses = append(st.Uses, m[1])
			} else if strings.HasPrefix(m[0], "${") || strings.Contains(path, m[0]) {
				p.warnAt(st.Line, "%s is not captured above: it stays as it is", m[0])
			}
		}
		return text
	})
	in := varsOf(st.Headers, st.Body)
	if st.Kind == KafkaMock {
		for _, v := range varsOf(st.Reply.Headers, st.Reply.Body) {
			if !slices.Contains(in, v) && !has(v) {
				p.errAt(st.Line, "$%s is not captured by the 'on' part of this mock", v)
			}
		}
		return known
	}
	if st.From != "" && !has(st.From) {
		p.errAt(st.Line, "$%s has no value here: variables are captured by the checks above", st.From)
	}
	if st.As != "" && has(st.As) {
		p.errAt(st.Line, "$%s already has a value: choose another name after 'as'", st.As)
	}
	for _, v := range st.filterVars() {
		if !has(v) {
			p.errAt(st.Line, "$%s is not captured by a Then above: a filter only uses variables", v)
		}
	}
	if st.Role == Expectation && !st.Negated && !st.Still {
		if st.As != "" {
			in = append(in, st.As)
		}
		return append(known, in...)
	}
	for _, v := range in {
		switch {
		case has(v):
		case st.Negated || st.Still:
			p.errAt(st.Line, "$%s is not captured by a Then above: 'Then not' and 'Then still' only compare", v)
		default:
			p.errAt(st.Line, "$%s has no value here: variables are captured by the checks above", v)
		}
	}
	return known
}

// Fill is the step with the values of the variables inside its texts. Those that are a whole value ("$name") stay: who
// compares knows them.
func (st Step) Fill(vars jsonmatch.Vars) Step {
	if len(st.Uses) == 0 {
		return st
	}
	st.texts(func(text string, kind textKind) string {
		put := func(name, whole string) string {
			v, ok := vars[name]
			if !ok || !slices.Contains(st.Uses, name) {
				return whole
			}
			s := jsonmatch.Text(v)
			switch kind {
			case pathText:
				return inPath(s)
			case sqlText:
				return inSQL(s)
			case jsonText:
				return inJSON(s)
			}
			return s
		}
		text = braced.ReplaceAllStringFunc(text, func(s string) string { return put(s[2:len(s)-1], s) })
		if kind == keyText || kind == pathText {
			text = bare.ReplaceAllStringFunc(text, func(s string) string { return put(s[1:], s) })
		}
		return text
	})
	return st
}
