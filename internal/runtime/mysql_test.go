package runtime

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestMySQLValues(t *testing.T) {
	for _, c := range []struct {
		typ  string
		in   any
		want any
	}{
		{"DECIMAL", []byte("39.80"), json.Number("39.80")},
		{"UNSIGNED INT", []byte("7"), json.Number("7")},
		{"VARCHAR", []byte("7"), "7"},
		{"JSON", []byte(`{"a":[1]}`), map[string]any{"a": []any{json.Number("1")}}},
		{"BIT", []byte{1, 0}, uint64(256)},
		{"BINARY", []byte{0xff, 0x00}, "base64:/wA="},
		{"DATETIME", time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC), "2026-12-12T10:00:00Z"},
		{"BIGINT", int64(3), int64(3)},
		{"VARCHAR", nil, nil},
	} {
		if got := mysqlValue(c.typ, c.in); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s %v = %#v, want %#v", c.typ, c.in, got, c.want)
		}
	}
	if !keepTable("DATABASECHANGELOG") || keepTable("orders") {
		t.Error("migration history must survive a reset, the rest must not")
	}
}
