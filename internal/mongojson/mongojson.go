// Package mongojson converts between MongoDB documents and the JSON people write in scenarios. Reading takes
// Extended JSON ({"$oid": "..."}, {"$date": "..."}) and keeps the order of the fields; writing is plain JSON: ids are
// their hexadecimal text, dates RFC 3339 and every number a number.
package mongojson

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Parse reads a document.
func Parse(text []byte) (bson.D, error) {
	var d bson.D
	if err := bson.UnmarshalExtJSON(text, false, &d); err != nil {
		return nil, err
	}
	if d == nil {
		return nil, errors.New("expected a document {...}")
	}
	return d, nil
}

// Value turns a decoded BSON value into a JSON one (numbers as json.Number).
func Value(v any) any {
	switch t := v.(type) {
	case bson.D:
		out := make(map[string]any, len(t))
		for _, e := range t {
			out[e.Key] = Value(e.Value)
		}
		return out
	case bson.A:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = Value(e)
		}
		return out
	case nil, bson.Null, bson.Undefined:
		return nil
	case string, bool:
		return t
	case int32, int64:
		return json.Number(fmt.Sprint(t))
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			return fmt.Sprint(t) // JSON has no such numbers
		}
		return json.Number(fmt.Sprint(t))
	case bson.Decimal128:
		if t.IsNaN() || t.IsInf() != 0 {
			return t.String()
		}
		return json.Number(t.String())
	case bson.ObjectID:
		return t.Hex()
	case bson.DateTime:
		return t.Time().UTC().Format(time.RFC3339Nano)
	case bson.Timestamp:
		return time.Unix(int64(t.T), 0).UTC().Format(time.RFC3339Nano)
	case bson.Symbol:
		return string(t)
	case bson.Regex:
		return "/" + t.Pattern + "/" + t.Options
	case bson.Binary:
		if t.Subtype == bson.TypeBinaryUUID && len(t.Data) == 16 {
			return fmt.Sprintf("%x-%x-%x-%x-%x", t.Data[0:4], t.Data[4:6], t.Data[6:8], t.Data[8:10], t.Data[10:16])
		}
		return "base64:" + base64.StdEncoding.EncodeToString(t.Data)
	}
	return fmt.Sprint(v)
}
