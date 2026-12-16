// Package jsonmatch compares an expected JSON (from a .flowyard) with an actual one, partially:
// only the fields written in the expectation are checked; "*" accepts any value; numbers compare by value; "$name"
// captures a value the first time and compares with it from then on. {"$exactly": {...}} is an object without other fields.
package jsonmatch

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
)

// Exactly, as the only field of an object, says that the value in it has nothing that is not written, at any depth.
const Exactly = "$exactly"

// Inside returns what an Exactly object has inside, or the value itself.
func Inside(v any) (inner any, exact bool) {
	if o, ok := v.(map[string]any); ok && len(o) == 1 {
		if inner, ok := o[Exactly]; ok {
			return inner, true
		}
	}
	return v, false
}

// Wildcard accepts any value (the field must exist).
const Wildcard = "*"

// Decode parses JSON keeping numbers exact.
func Decode(s string) (any, error) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

// Match returns the differences between expected and actual (empty means it matches). Variables are not
// special here.
func Match(expected, actual any) []string {
	var m matcher
	m.match(expected, actual, "$")
	return m.diffs
}

// leaves counts the values written in an expectation: how much is wrong when all of it is missing.
func leaves(v any) int {
	n := 0
	switch t := v.(type) {
	case map[string]any:
		for _, e := range t {
			n += leaves(e)
		}
	case []any:
		for _, e := range t {
			n += leaves(e)
		}
	}
	return max(n, 1)
}

type matcher struct {
	vars     Vars // nil: "$name" is an ordinary string
	captured Vars
	diffs    []string
	off      int  // how many of the expected values are wrong
	exact    bool // inside of an Exactly
}

func (m *matcher) match(exp, act any, path string) {
	add := func(format string, a ...any) {
		m.diffs = append(m.diffs, path+": "+fmt.Sprintf(format, a...))
		m.off += leaves(exp)
	}

	if s, ok := exp.(string); ok && s == Wildcard {
		return
	}
	if inner, ok := Inside(exp); ok {
		was := m.exact
		m.exact = true
		m.match(inner, act, path)
		m.exact = was
		return
	}
	if name, ok := Var(exp); ok && m.vars != nil {
		if d := m.variable(name, act); d != "" {
			add("%s", d)
		}
		return
	}
	switch e := exp.(type) {
	case map[string]any:
		a, ok := act.(map[string]any)
		if !ok {
			add("expected an object, got %s", show(act))
			return
		}
		keys := make([]string, 0, len(e))
		for k := range e {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v, ok := a[k]
			if !ok {
				m.diffs = append(m.diffs, path+": "+fmt.Sprintf("missing field '%s'", k))
				m.off += leaves(e[k])
				continue
			}
			m.match(e[k], v, path+"."+k)
		}
		if m.exact {
			m.extra(e, a, path)
		}
	case []any:
		a, ok := act.([]any)
		if !ok {
			add("expected an array, got %s", show(act))
			return
		}
		if len(a) != len(e) {
			add("expected %d element(s), got %d", len(e), len(a))
			return
		}
		for i := range e {
			m.match(e[i], a[i], fmt.Sprintf("%s[%d]", path, i))
		}
	default:
		if !equalScalar(exp, act) {
			add("expected %s, got %s", show(exp), show(act))
		}
	}
}

// extra reports the fields that are not expected.
func (m *matcher) extra(expected, actual map[string]any, path string) {
	var names []string
	for k := range actual {
		if _, ok := expected[k]; !ok {
			names = append(names, "'"+k+"'")
		}
	}
	if len(names) == 0 {
		return
	}
	slices.Sort(names)
	m.off += len(names)
	const most = 10
	text := strings.Join(names[:min(len(names), most)], ", ")
	if len(names) > most {
		text += fmt.Sprintf(" and %d more", len(names)-most)
	}
	m.diffs = append(m.diffs, fmt.Sprintf("%s: %d field(s) that should not be there: %s", path, len(names), text))
}

func equalScalar(a, b any) bool {
	fa, aNum := num(a)
	fb, bNum := num(b)
	if aNum || bNum {
		return aNum && bNum && fa == fb
	}
	return a == b
}

func num(v any) (float64, bool) {
	switch t := v.(type) {
	case json.Number:
		f, err := t.Float64()
		return f, err == nil
	case float64:
		return t, true
	case int:
		return float64(t), true
	}
	return 0, false
}

func show(v any) string {
	if v == nil {
		return "null"
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}
