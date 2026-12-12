package avrojson

import (
	"encoding/json"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hamba/avro/v2"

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
	if err := avro.Unmarshal(s, b, &native); err != nil {
		t.Fatal(err)
	}
	if native["amount"].(*big.Rat).Cmp(big.NewRat(398, 10)) != 0 || native["fee"].(*big.Rat).Cmp(big.NewRat(-125, 100)) != 0 ||
		!native["at"].(time.Time).Equal(time.Date(2026, 12, 12, 10, 0, 0, 5e8, time.UTC)) || native["note"] != "hi" || native["retries"] != 1 {
		t.Errorf("native = %v", native)
	}
	again, err := avro.Marshal(s, native)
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
