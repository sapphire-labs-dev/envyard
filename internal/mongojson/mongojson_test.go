package mongojson

import (
	"encoding/json"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestValues(t *testing.T) {
	d, err := Parse([]byte(`{"_id": {"$oid": "65f000000000000000000001"}, "at": {"$date": "2026-12-12T10:00:00.5Z"}, "n": 1,
		"big": 9007199254740993, "half": 1.5, "price": {"$numberDecimal": "39.80"}, "list": [1, {"a": null}], "ok": true,
		"uuid": {"$uuid": "2f1c8f0e-0000-4000-8000-000000000000"}, "raw": {"$binary": {"base64": "/wA=", "subType": "00"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := bson.Marshal(d) // as it comes from the server
	if err != nil {
		t.Fatal(err)
	}
	var back bson.D
	if err := bson.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(Value(back))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"_id":"65f000000000000000000001","at":"2026-12-12T10:00:00.5Z","big":9007199254740993,"half":1.5,` +
		`"list":[1,{"a":null}],"n":1,"ok":true,"price":39.80,"raw":"base64:/wA=","uuid":"2f1c8f0e-0000-4000-8000-000000000000"}`
	if string(got) != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

func TestParse(t *testing.T) {
	d, err := Parse([]byte(`{"insert": "z", "documents": [{"b": 1, "a": 2}]}`))
	if err != nil || d[0].Key != "insert" { // the server takes the first field as the command
		t.Errorf("%v %v", d, err)
	}
	for _, bad := range []string{`[]`, `{"a": }`, `{"_id": {"$oid": "x"}}`, `null`} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Errorf("%s was accepted", bad)
		}
	}
}
