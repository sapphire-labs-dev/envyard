package runtime

import (
	"bytes"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

func TestRepliesTo(t *testing.T) {
	binaryID := []byte{0xff, 0x00, 0xfe, 0x01} // like Spring's kafka_correlationId
	rec := &kgo.Record{Topic: "x", Key: []byte("k"), Value: []byte(`{"id": 7, "sku": "A"}`),
		Headers: []kgo.RecordHeader{{Key: "corr", Value: binaryID}}}
	mocks := []agentapi.KafkaMock{
		{Topic: "x", ReplyTopic: "z", Reply: []byte(`{"from": "general"}`)},
		{Topic: "x", Headers: map[string]string{"corr": "$c"}, Match: []byte(`{"id": "$id", "sku": "A"}`),
			ReplyTopic: "z", ReplyHeaders: map[string]string{"corr": "$c", "n": "$id"}, Reply: []byte(`{"id": "$id", "ok": true}`)},
		{Topic: "x", Match: []byte(`{"sku": "B"}`), ReplyTopic: "z", Reply: []byte(`{"from": "B"}`)},
		{Topic: "y", ReplyTopic: "z", Reply: []byte(`{"from": "y"}`)},
		{Topic: "x", ReplyTopic: "w", Reply: []byte(`{"from": "w"}`)},
	}
	got := repliesTo(mocks, rec, string(rec.Value), func(_ agentapi.KafkaMock, b []byte) ([]byte, error) { return b, nil })
	if len(got) != 2 || got[0].Topic != "w" || got[1].Topic != "z" {
		t.Fatalf("replies = %+v", got)
	}
	z := got[1]
	if string(z.Value) != `{"id":7,"ok":true}` || string(z.Key) != "k" {
		t.Errorf("reply = %s key %s", z.Value, z.Key)
	}
	if len(z.Headers) != 2 || !bytes.Equal(z.Headers[0].Value, binaryID) || string(z.Headers[1].Value) != "7" {
		t.Errorf("headers = %v", z.Headers)
	}
}

func TestHeaderTextKeepsEveryByte(t *testing.T) {
	for _, v := range []string{"", "acme", "\xff\x00", "base64:AAAA", "base64:not base64"} {
		if got := string(headerBytes(headerText([]byte(v)))); got != v {
			t.Errorf("%q became %q", v, got)
		}
	}
}

func TestMockedMessagesAreTagged(t *testing.T) {
	m := mockSet{published: map[string]bool{recordID("z", 0, 5): true}}
	msgs := []agentapi.Message{{Topic: "z", Offset: 4}, {Topic: "z", Offset: 5}}
	m.tag(msgs)
	if msgs[0].Mocked || !msgs[1].Mocked {
		t.Errorf("msgs = %+v", msgs)
	}
}
