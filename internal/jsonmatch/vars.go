package jsonmatch

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Vars are captured values by name (without the $).
type Vars map[string]any

var varRe = regexp.MustCompile(`^\$([A-Za-z_][A-Za-z0-9_]*)$`)

// Var returns the name of a variable: a string that is just "$name".
func Var(v any) (string, bool) {
	s, ok := v.(string)
	if !ok {
		return "", false
	}
	m := varRe.FindStringSubmatch(s)
	if m == nil {
		return "", false
	}
	return m[1], true
}

// MatchVars is Match with variables: one in vars must have that value (the same one in text, so that 42 in a body
// equals "42" in a header); any other captures what it finds. Captures only count when there are no differences.
func MatchVars(expected, actual any, vars Vars) ([]string, Vars) {
	m := newMatcher(vars)
	m.match(expected, actual, "$")
	return m.result()
}

// Distance is how many of the expected values an actual one does not have: 0 when it matches.
func Distance(expected, actual any, vars Vars) int {
	m := newMatcher(vars)
	m.match(expected, actual, "$")
	return m.off
}

// MatchMessage matches headers and then the body, which is not compared when hasBody is false. Header names
// ignore case with foldNames (HTTP does, Kafka does not). What names the body in the differences.
func MatchMessage(headers map[string]string, hasBody bool, body any, actualHeaders map[string]string,
	actualBody, what string, foldNames bool, vars Vars) ([]string, Vars) {
	m := newMatcher(vars)
	names := make([]string, 0, len(headers))
	for k := range headers {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		v, ok := header(actualHeaders, k, foldNames)
		if !ok {
			m.diffs = append(m.diffs, fmt.Sprintf("header '%s' is missing", k))
			continue
		}
		m.match(headers[k], v, "header '"+k+"'")
	}
	if hasBody {
		if v, err := Decode(actualBody); err != nil {
			m.diffs = append(m.diffs, what+" is not JSON")
		} else {
			m.match(body, v, "$")
		}
	}
	return m.result()
}

func header(h map[string]string, name string, fold bool) (string, bool) {
	if v, ok := h[name]; ok || !fold {
		return v, ok
	}
	for k, v := range h {
		if strings.EqualFold(k, name) {
			return v, true
		}
	}
	return "", false
}

func newMatcher(vars Vars) *matcher {
	if vars == nil {
		vars = Vars{}
	}
	return &matcher{vars: vars, captured: Vars{}}
}

func (m *matcher) result() ([]string, Vars) {
	if len(m.diffs) > 0 {
		return m.diffs, nil
	}
	return nil, m.captured
}

func (m *matcher) variable(name string, act any) string {
	want, ok := m.vars[name]
	if !ok {
		want, ok = m.captured[name]
	}
	if !ok {
		m.captured[name] = act
		return ""
	}
	if sameNumber(want, act) || Text(want) == Text(act) {
		return ""
	}
	return fmt.Sprintf("expected $%s (%s), got %s", name, show(want), show(act))
}

func sameNumber(a, b any) bool {
	fa, aNum := num(a)
	fb, bNum := num(b)
	return aNum && bNum && fa == fb
}

// Text is a value as a header carries it: strings as they are, the rest as JSON.
func Text(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

// Names returns the variables used in a value (repeated ones too).
func Names(v any) []string {
	var out []string
	replace(v, func(name string) any { out = append(out, name); return nil })
	return out
}

// Fill replaces variables with their values; unknown ones stay as they are.
func Fill(v any, vars Vars) any {
	return replace(v, func(name string) any {
		if val, ok := vars[name]; ok {
			return val
		}
		return "$" + name
	})
}

// varInText is a variable inside JSON text. With a colon after it, it is a name (a MongoDB operator), not a value.
var varInText = regexp.MustCompile(`"\$([A-Za-z_][A-Za-z0-9_]*)"(\s*:)?`)

// NamesInText is Names for JSON text.
func NamesInText(text string) []string {
	var out []string
	for _, m := range varInText.FindAllStringSubmatch(text, -1) {
		if m[2] == "" {
			out = append(out, m[1])
		}
	}
	return out
}

// FillText is Fill for JSON text, which keeps the order of its fields.
func FillText(text string, vars Vars) string {
	return varInText.ReplaceAllStringFunc(text, func(s string) string {
		m := varInText.FindStringSubmatch(s)
		v, ok := vars[m[1]]
		if !ok || m[2] != "" {
			return s
		}
		b, err := json.Marshal(v)
		if err != nil {
			return s
		}
		return string(b)
	})
}

// Blank replaces variables with the wildcard: what is known about them before running. What is inside of an Exactly goes
// in its place.
func Blank(v any) any {
	return unwrap(replace(v, func(string) any { return Wildcard }))
}

func unwrap(v any) any {
	v, _ = Inside(v)
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = unwrap(e)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = unwrap(e)
		}
		return out
	}
	return v
}

// HasExactly says whether there is an Exactly somewhere in a value.
func HasExactly(v any) bool {
	if _, ok := Inside(v); ok {
		return true
	}
	switch t := v.(type) {
	case map[string]any:
		for _, e := range t {
			if HasExactly(e) {
				return true
			}
		}
	case []any:
		for _, e := range t {
			if HasExactly(e) {
				return true
			}
		}
	}
	return false
}

func replace(v any, with func(name string) any) any {
	if name, ok := Var(v); ok {
		return with(name)
	}
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = replace(e, with)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = replace(e, with)
		}
		return out
	}
	return v
}
