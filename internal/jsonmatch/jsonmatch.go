// Package jsonmatch compares an expected JSON (from a .flowyard) with an actual one, partially:
// only the fields written in the expectation are checked; "*" accepts any value; numbers compare by value; "$name"
// captures a value the first time and compares with it from then on.
package jsonmatch

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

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

type matcher struct {
	vars     Vars // nil: "$name" is an ordinary string
	captured Vars
	diffs    []string
}

func (m *matcher) match(exp, act any, path string) {
	add := func(format string, a ...any) { m.diffs = append(m.diffs, path+": "+fmt.Sprintf(format, a...)) }

	if s, ok := exp.(string); ok && s == Wildcard {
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
				add("missing field '%s'", k)
				continue
			}
			m.match(e[k], v, path+"."+k)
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
