package runtime

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

func TestKeyMatches(t *testing.T) {
	for _, c := range []struct {
		pattern, key string
		want         bool
	}{
		{"a/b.json", "a/b.json", true},
		{"a/b.json", "a/b.jsonx", false},
		{"a/*.json", "a/2026/b.json", true},
		{"*", "anything/at all", true},
		{"a/*/c*.csv", "a/b/c-1.csv", true},
		{"a/*/c*.csv", "a/c-1.csv", false},
		{"ab*ba", "aba", false},
	} {
		if got := model.Matches(c.pattern, c.key); got != c.want {
			t.Errorf("%s ~ %s = %v", c.pattern, c.key, got)
		}
	}
}

// TestS3 needs a storage: S3_TEST_ENDPOINT=localhost:9000, with the keys envyard / envyard-secret.
func TestS3(t *testing.T) {
	endpoint := os.Getenv("S3_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("S3_TEST_ENDPOINT is not set")
	}
	a := NewAgent("ns", nil)
	a.S3 = S3Config{Endpoint: endpoint, AccessKey: "envyard", SecretKey: "envyard-secret", Region: "us-east-1"}
	call := func(path string, req any) string {
		t.Helper()
		b, _ := json.Marshal(req)
		w := httptest.NewRecorder()
		a.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b)))
		if w.Code >= 300 {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body)
		}
		return w.Body.String()
	}
	objects := func(key string) []agentapi.Object {
		t.Helper()
		var res agentapi.ObjectsResult
		if err := json.Unmarshal([]byte(call("/s3/objects", agentapi.ObjectsRequest{Bucket: "b-1", Key: key})), &res); err != nil {
			t.Fatal(err)
		}
		return res.Objects
	}
	// a service writes with its own client
	service := NewAgent("ns", nil)
	service.S3 = a.S3
	put := func(who *Agent, key, body string) {
		t.Helper()
		b, _ := json.Marshal(agentapi.PutObject{Bucket: "b-1", Key: key, Body: body, ContentType: "text/csv", Headers: map[string]string{"X-Amz-Meta-Origin": "test"}})
		w := httptest.NewRecorder()
		who.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/s3/put", bytes.NewReader(b)))
		if w.Code >= 300 {
			t.Fatalf("put: %s", w.Body)
		}
	}

	call("/s3/buckets", agentapi.BucketsRequest{Buckets: []string{"b-1", "b-2"}})
	call("/s3/buckets", agentapi.BucketsRequest{Buckets: []string{"b-1", "b-2"}}) // again: nothing to do
	call("/reset", agentapi.ResetRequest{S3: true})
	put(service, "old/kept.csv", "x")
	call("/s3/mark", agentapi.BucketsRequest{Buckets: []string{"b-1"}})
	if got := objects("*"); len(got) != 0 {
		t.Fatalf("after the mark: %+v", got)
	}
	put(service, "out/1.csv", "a,b\n1,2\n")
	put(a, "in/1 é+.bin", "base64:/wA=")
	if got := objects("out/*.csv"); len(got) != 1 || got[0].Body != "a,b\n1,2\n" || got[0].Mine ||
		got[0].Headers["Content-Type"] != "text/csv" || got[0].Headers["x-amz-meta-origin"] != "test" {
		t.Errorf("written by a service: %+v", got)
	}
	if got := objects("in/*"); len(got) != 1 || got[0].Key != "in/1 é+.bin" || got[0].Body != "base64:/wA=" || !got[0].Mine {
		t.Errorf("written by Envyard: %+v", got)
	}
	put(service, "old/kept.csv", "changed")
	if got := objects("old/kept.csv"); len(got) != 1 || got[0].Body != "changed" {
		t.Errorf("overwritten: %+v", got)
	}
	call("/s3/mark", agentapi.BucketsRequest{Buckets: []string{"b-1"}})
	put(service, "out/1.csv", "a,b\n1,2\n")
	if got := objects("*"); len(got) != 1 || got[0].Key != "out/1.csv" {
		t.Errorf("written again with the same content: %+v", got)
	}
	put(service, "out/big", strings.Repeat("x", maxBody+1))
	if got := objects("out/big"); len(got) != 1 || !strings.Contains(got[0].Error, "bytes") {
		t.Errorf("big: %d", len(got))
	}
	call("/reset", agentapi.ResetRequest{S3: true})
	if got := objects("*"); len(got) != 0 {
		t.Errorf("after the reset: %+v", got)
	}
}
