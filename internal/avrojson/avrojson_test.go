package avrojson

import (
	"encoding/json"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/avro"

	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

const payment = `{"type":"record","name":"Payment","namespace":"acme","fields":[
	{"name":"id","type":{"type":"string","logicalType":"uuid"}},
	{"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
	{"name":"fee","type":{"type":"fixed","name":"Fee","size":4,"logicalType":"decimal","precision":6,"scale":2}},
	{"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
	{"name":"day","type":{"type":"int","logicalType":"date"}},
	{"name":"status","type":{"type":"enum","name":"Status","symbols":["APPROVED","DECLINED"]}},
	{"name":"note","type":["null","string"],"default":null},
	{"name":"ref","type":["null","long","string",{"type":"record","name":"Ref","fields":[{"name":"n","type":"int"}]}]},
	{"name":"items","type":{"type":"array","items":"Ref"}},
	{"name":"tags","type":{"type":"map","values":"double"}},
	{"name":"raw","type":"bytes"},
	{"name":"ok","type":"boolean"},
	{"name":"retries","type":"int","default":3}]}`

const paymentJSON = `{"id":"2f1c8f0e-0000-4000-8000-000000000000","amount":39.80,"fee":-1.25,"at":"2026-12-12T10:00:00.5Z","day":"2026-12-12",
	"status":"APPROVED","note":"hi","ref":{"n":7},"items":[{"n":1},{"n":2}],"tags":{"a":1.5},"raw":"base64:/wA=","ok":true,"retries":1}`

func decodeJSON(t *testing.T, s string) any {
	t.Helper()
	v, err := jsonmatch.Decode(s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestRoundTrip(t *testing.T) {
	s, err := Parse(payment)
	if err != nil {
		t.Fatal(err)
	}
	want := decodeJSON(t, paymentJSON)
	b, err := Encode(s, want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(s, b)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("got  %v\nwant %v (%v)", got, want, err)
	}

	// the library, which services use, reads the same thing
	var native map[string]any
	library := avro.MustParse(payment)
	if _, err := library.Decode(b, &native); err != nil {
		t.Fatal(err)
	}
	if native["amount"].(*big.Rat).Cmp(big.NewRat(398, 10)) != 0 || native["fee"].(*big.Rat).Cmp(big.NewRat(-125, 100)) != 0 ||
		!native["at"].(time.Time).Equal(time.Date(2026, 12, 12, 10, 0, 0, 5e8, time.UTC)) || native["note"] != "hi" || native["retries"] != int32(1) {
		t.Errorf("native = %v", native)
	}
	again, err := library.Encode(native)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Decode(s, again); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("from the library: %v (%v)", got, err)
	}
}

func TestDefaultsAndErrors(t *testing.T) {
	s, err := Parse(`{"type":"record","name":"R","fields":[{"name":"n","type":"int"},{"name":"o","type":["null","string"],"default":null},
		{"name":"d","type":"string","default":"x"},{"name":"p","type":["null",{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}],"default":null}]}`)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Encode(s, map[string]any{"n": json.Number("1")})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := Decode(s, b); !reflect.DeepEqual(got, decodeJSON(t, `{"n":1,"o":null,"d":"x","p":null}`)) {
		t.Errorf("got %v", got)
	}
	for in, want := range map[string]string{
		`{}`:                   "missing field 'n'",
		`{"n": 1, "typo": 1}`:  "unknown field 'typo'",
		`{"n": "1"}`:           "$.n: expected an integer",
		`{"n": 3000000000}`:    "$.n: expected an integer (int)",
		`{"n": 1, "o": 5}`:     "no type of the union takes 5",
		`{"n": 1, "p": 1.234}`: "more than 2 decimal places",
		`{"n": 1, "d": null}`:  "expected a string, got null",
	} {
		if _, err := Encode(s, decodeJSON(t, in)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", in, err, want)
		}
	}
	for _, data := range [][]byte{{2, 9}, {2}, {}} {
		if v, err := Decode(s, data); err == nil {
			t.Errorf("%v was decoded as %v", data, v)
		}
	}
}

func TestReferencesAndVersionsDoNotMix(t *testing.T) {
	money := `{"type":"record","name":"Money","namespace":"acme","fields":[{"name":"v","type":"int"}]}`
	s, err := Parse(`{"type":"record","name":"P","namespace":"acme","fields":[{"name":"m","type":"acme.Money"}]}`, money)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Encode(s, decodeJSON(t, `{"m":{"v":1}}`))
	if err != nil || len(b) != 1 {
		t.Errorf("%v %v", b, err)
	}
	if _, err := Parse(strings.Replace(money, `"int"`, `"string"`, 1)); err != nil {
		t.Errorf("another version of the same name: %v", err)
	}
}

func TestHostileMessages(t *testing.T) {
	huge := []byte{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01} // math.MaxInt64
	least := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}
	for _, schema := range []string{
		`{"type":"array","items":"int"}`, `{"type":"array","items":"null"}`, `{"type":"map","values":"int"}`,
		`{"type":"map","values":"null"}`, `"bytes"`, `"string"`, `["null","int"]`,
	} {
		s, err := Parse(schema)
		if err != nil {
			t.Fatal(err)
		}
		for _, data := range [][]byte{huge, least, append(least[:10:10], huge...)} {
			done := make(chan error, 1)
			go func() { _, err := Decode(s, data); done <- err }()
			select {
			case err := <-done:
				if err == nil {
					t.Errorf("%s: %v was decoded", schema, data)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s: still decoding %v", schema, data)
			}
		}
	}
}

func TestNamesUnionsAndDefaults(t *testing.T) {
	for _, c := range []struct{ schema, in, want string }{
		{`{"type":"record","name":"Node","namespace":"a","fields":[{"name":"n","type":"int"},{"name":"next","type":["null","Node"],"default":null}]}`,
			`{"n":1,"next":{"n":2}}`, `{"n":1,"next":{"n":2,"next":null}}`},
		{`{"type":"record","name":"a.b.R","fields":[{"name":"x","type":{"type":"fixed","name":"F","size":2}},{"name":"y","type":["F","null"]},{"name":"z","type":"a.b.F"}]}`,
			`{"x":"ab","y":"cd","z":"ef"}`, `{"x":"ab","y":"cd","z":"ef"}`},
		// a value that looks like the tag of a union
		{`["null","int",{"type":"map","values":"int"}]`, `{"int":1}`, `{"int":1}`},
		{`["null",{"type":"long","logicalType":"timestamp-micros"},"string"]`, `"2026-12-12T10:00:00.000001Z"`, `"2026-12-12T10:00:00.000001Z"`},
		{`["null",{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}]`, `-1.5`, `-1.50`},
		{`["string","null"]`, `null`, `null`},
		// not a date: the logical type is not on the type
		{`{"type":"record","name":"R","fields":[{"name":"d","type":"int","logicalType":"date"}]}`, `{"d":3}`, `{"d":3}`},
		{`{"type":"string","logicalType":"uuid"}`, `"not-a-uuid"`, `"not-a-uuid"`},
		{`{"type":"fixed","name":"U","size":16,"logicalType":"uuid"}`, `"0123456789abcdef"`, `"0123456789abcdef"`},
		{`{"type":"int","logicalType":"time-millis"}`, `1000`, `1000`},
		{`{"type":"long","logicalType":"timestamp-nanos"}`, `1000`, `1000`},
		{`"float"`, `0.1`, `0.1`},
		{`{"type":"record","name":"D","fields":[{"name":"b","type":"bytes","default":"\u00ff"},{"name":"l","type":{"type":"array","items":"int"},"default":[1]},
			{"name":"d","type":{"type":"int","logicalType":"date"},"default":1}]}`, `{}`, `{"b":"base64:/w==","l":[1],"d":"1970-01-02"}`},
	} {
		s, err := Parse(c.schema)
		if err != nil {
			t.Errorf("%s: %v", c.schema, err)
			continue
		}
		b, err := Encode(s, decodeJSON(t, c.in))
		if err != nil {
			t.Errorf("%s: %v", c.schema, err)
			continue
		}
		if got, err := Decode(s, b); err != nil || !reflect.DeepEqual(got, decodeJSON(t, c.want)) {
			t.Errorf("%s: got %v (%v), want %s", c.schema, got, err, c.want)
		}
	}
}
