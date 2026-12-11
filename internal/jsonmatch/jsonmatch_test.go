package jsonmatch

import (
	"strings"
	"testing"
)

func mustDecode(t *testing.T, s string) any {
	t.Helper()
	v, err := Decode(s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestMatch(t *testing.T) {
	cases := []struct {
		exp, act string
		diff     string // "" = match; otherwise a substring of the first diff
	}{
		{`{"a": 1}`, `{"a": 1, "b": 2}`, ""},                     // extra fields ignored
		{`{"amount": 39.80}`, `{"amount": 39.8}`, ""},            // numbers by value
		{`{"id": "*"}`, `{"id": 42}`, ""},                        // wildcard
		{`{"id": "*"}`, `{}`, "missing field 'id'"},              // wildcard needs the field
		{`{"o": {"s": "OK"}}`, `{"o": {"s": "OK", "x": 1}}`, ""}, // nested partial
		{`{"o": {"s": "OK"}}`, `{"o": {"s": "NO"}}`, `$.o.s: expected "OK", got "NO"`},
		{`[{"a": 1}, {"a": 2}]`, `[{"a": 1, "b": 0}, {"a": 2}]`, ""}, // arrays elementwise
		{`[1, 2]`, `[1]`, "expected 2 element(s), got 1"},
		{`{"n": 1}`, `{"n": "1"}`, `expected 1, got "1"`}, // no type coercion
		{`{"b": true}`, `{"b": true}`, ""},
		{`{"x": null}`, `{"x": null}`, ""},
		{`{"o": {}}`, `{"o": []}`, "expected an object"},
	}
	for _, c := range cases {
		d := Match(mustDecode(t, c.exp), mustDecode(t, c.act))
		if c.diff == "" && len(d) > 0 {
			t.Errorf("%s vs %s: unexpected %v", c.exp, c.act, d)
		}
		if c.diff != "" && (len(d) == 0 || !strings.Contains(d[0], c.diff)) {
			t.Errorf("%s vs %s: want %q, got %v", c.exp, c.act, c.diff, d)
		}
	}
}
