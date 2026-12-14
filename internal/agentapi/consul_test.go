package agentapi

import "testing"

func TestParseKV(t *testing.T) {
	kv, err := ParseKV([]byte(`[{"key":"a/b","flags":0,"value":"MzA="},{"key":"empty","flags":0,"value":""}]`))
	if err != nil || string(kv["a/b"]) != "30" || len(kv) != 2 {
		t.Errorf("%v %v", kv, err)
	}
	for _, bad := range []string{`{}`, `[{"value":"MzA="}]`, `[{"key":"a","value":"not base64!"}]`} {
		if _, err := ParseKV([]byte(bad)); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
}
