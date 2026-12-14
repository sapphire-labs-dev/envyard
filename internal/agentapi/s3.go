package agentapi

import (
	"cmp"
	"encoding/json"
	"path/filepath"
	"strings"
	"time"
)

// FileTimeout is how long an object may take to be written from a file.
const FileTimeout = 5 * time.Minute

// BucketsRequest names S3 buckets: to create them, or to remember what they have (later reads only return what
// changed after that).
type BucketsRequest struct {
	Buckets []string `json:"buckets"`
}

// PutObject writes an object.
type PutObject struct {
	Bucket      string            `json:"bucket"`
	Key         string            `json:"key"`
	Body        string            `json:"body"` // see ObjectText
	ContentType string            `json:"contentType"`
	Headers     map[string]string `json:"headers,omitempty"` // Content-Type and x-amz-meta-*
}

// ObjectsRequest asks for the objects written since the mark. Key may have * for any text.
type ObjectsRequest struct {
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
}

// ObjectsResult holds the objects found, oldest first.
type ObjectsResult struct {
	Objects []Object `json:"objects"`
}

// Object is an S3 object as the agent read it.
type Object struct {
	Key     string            `json:"key"`
	Body    string            `json:"body"`            // text, or base64:... when it is not
	Error   string            `json:"error,omitempty"` // why Body was not read
	Headers map[string]string `json:"headers"`         // Content-Type and x-amz-meta-*
	Mine    bool              `json:"mine,omitempty"`  // Envyard wrote it, not a service
	Time    time.Time         `json:"time"`
}

// BinaryPrefix marks a Kafka header that is not text, such as the correlation id of Spring's ReplyingKafkaTemplate.
const BinaryPrefix = "base64:"

// ObjectText is the content of a JSON value as Envyard puts it in an object, and its content type: a string is
// the content itself (base64:... for binary), anything else is written as JSON.
func ObjectText(v any) (text, contentType string) {
	if s, ok := v.(string); ok {
		if strings.HasPrefix(s, BinaryPrefix) {
			return s, "application/octet-stream"
		}
		return s, "text/plain; charset=utf-8"
	}
	b, _ := json.Marshal(v)
	return string(b), "application/json"
}

// contentTypes do not come from the system: they would be different on each machine.
var contentTypes = map[string]string{
	".pdf": "application/pdf", ".json": "application/json", ".xml": "application/xml", ".zip": "application/zip",
	".gz": "application/gzip", ".csv": "text/csv", ".txt": "text/plain; charset=utf-8", ".html": "text/html; charset=utf-8",
	".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif", ".webp": "image/webp", ".svg": "image/svg+xml",
}

// ContentTypeOf is the Content-Type of a file, by its name.
func ContentTypeOf(name string) string {
	return cmp.Or(contentTypes[strings.ToLower(filepath.Ext(name))], "application/octet-stream")
}
