package agentapi

import (
	"encoding/json"
	"net/url"
	"strings"
	"time"
)

// Record is one HTTP exchange seen by a proxy.
type Record struct {
	Seq         int64     `json:"seq"`
	Time        time.Time `json:"time"`
	Method      string    `json:"method"`
	Path        string    `json:"path"` // including query string
	RemoteIP    string    `json:"remoteIP"`
	Caller      string    `json:"caller,omitempty"` // filled by the agent from the pod IP
	Status      int       `json:"status"`
	RequestBody string    `json:"requestBody,omitempty"`
	RequestCut  bool      `json:"requestCut,omitempty"` // RequestBody is only the start of it
	// RequestHeaders has repeated headers joined with ", ".
	RequestHeaders map[string]string `json:"requestHeaders,omitempty"`
	ResponseBody   string            `json:"responseBody,omitempty"`
	Error          string            `json:"error,omitempty"`
	Stubbed        bool              `json:"stubbed,omitempty"` // answered by a Mock line, not forwarded
}

// HTTPAction asks the agent to call a service inside the cluster.
type HTTPAction struct {
	Service string            `json:"service"`
	Port    int               `json:"port"`
	Method  string            `json:"method"`
	Path    string            `json:"path"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
	Raw     []byte            `json:"raw,omitzero"` // the bytes to send, instead of Body
	// TimeoutMS is how long to wait for the response; 0 means DefaultHTTPTimeout.
	TimeoutMS int64 `json:"timeoutMs,omitempty"`
}

// Timeout is how long the action waits for the response.
func (a HTTPAction) Timeout() time.Duration {
	if a.TimeoutMS > 0 {
		return time.Duration(a.TimeoutMS) * time.Millisecond
	}
	return DefaultHTTPTimeout
}

// DefaultHTTPTimeout is how long an HTTPAction waits for the response unless it says otherwise.
const DefaultHTTPTimeout = 30 * time.Second

// HTTPResult is the response of an HTTPAction.
type HTTPResult struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body"`
}

// Content is what goes out: the raw bytes, when there are some, or the JSON.
func Content(body json.RawMessage, raw []byte) []byte {
	if raw != nil {
		return raw
	}
	return body
}

// Stub makes a proxy answer a request itself instead of forwarding it (Mock lines of a scenario).
type Stub struct {
	Method  string            `json:"method"`
	Path    string            `json:"path"` // with a query string, it must match exactly; without, any query matches
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
	Raw     []byte            `json:"raw,omitzero"` // the bytes to answer, instead of Body
}

// StubsRequest replaces the stubs of a service's proxy (an empty list removes them).
type StubsRequest struct {
	Service string `json:"service"`
	Stubs   []Stub `json:"stubs"`
}

// ClearRequest empties the recordings of some services' proxies.
type ClearRequest struct {
	Services []string `json:"services"`
}

// PathMatches compares an expected path with an actual request URI; the query string only counts
// when the expectation has one.
func PathMatches(expected, actual string) bool {
	if strings.Contains(expected, "?") {
		return expected == actual
	}
	u, err := url.Parse(actual)
	if err != nil {
		return expected == actual
	}
	return u.Path == expected
}
