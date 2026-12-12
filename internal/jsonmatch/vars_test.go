package jsonmatch

import (
	"reflect"
	"strings"
	"testing"
)

func TestMatchVars(t *testing.T) {
	cases := []struct {
		name, exp, act string
		vars           Vars
		diff           string
		captured       Vars
	}{
		{"captures", `{"id": "$id"}`, `{"id": "abc"}`, nil, "", Vars{"id": "abc"}},
		{"equal", `{"id": "$id"}`, `{"id": "abc"}`, Vars{"id": "abc"}, "", Vars{}},
		{"different", `{"id": "$id"}`, `{"id": "xyz"}`, Vars{"id": "abc"}, `$.id: expected $id ("abc"), got "xyz"`, nil},
		{"a number equals its text", `{"id": "$id"}`, `{"id": 42}`, Vars{"id": "42"}, "", Vars{}},
		{"twice in one message", `{"a": "$x", "b": "$x"}`, `{"a": 1, "b": 2}`, nil, "expected $x", nil},
		{"no capture from a mismatch", `{"id": "$id", "s": "OK"}`, `{"id": 1, "s": "NO"}`, nil, "$.s", nil},
		{"only whole names are variables", `{"a": "$5.00", "b": "$a b"}`, `{"a": "$5.00", "b": "$a b"}`, nil, "", Vars{}},
	}
	for _, c := range cases {
		d, captured := MatchVars(mustDecode(t, c.exp), mustDecode(t, c.act), c.vars)
		if (c.diff == "") != (len(d) == 0) || !strings.Contains(strings.Join(d, "; "), c.diff) {
			t.Errorf("%s: diffs = %v, want %q", c.name, d, c.diff)
		}
		if !reflect.DeepEqual(captured, c.captured) {
			t.Errorf("%s: captured = %v, want %v", c.name, captured, c.captured)
		}
	}
}

func TestMatchMessageHeaders(t *testing.T) {
	want := map[string]string{"X-Tenant": "$t"}
	got := map[string]string{"x-tenant": "acme"}
	if d, v := MatchMessage(want, false, nil, got, "not json", "body", true, nil); len(d) > 0 || v["t"] != "acme" {
		t.Errorf("HTTP header names ignore case: %v %v", d, v)
	}
	if d, _ := MatchMessage(want, false, nil, got, "", "body", false, nil); len(d) != 1 || !strings.Contains(d[0], "'X-Tenant' is missing") {
		t.Errorf("Kafka header names do not: %v", d)
	}
	if d, _ := MatchMessage(nil, true, map[string]any{}, nil, "not json", "the body", true, nil); len(d) != 1 {
		t.Errorf("diffs = %v", d)
	}
}
