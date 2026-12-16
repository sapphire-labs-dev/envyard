package agentapi

import "encoding/json"

// Fault is what a proxy does to every request, before its stubs and the service. The zero value is none.
type Fault struct {
	DelayMS int64 `json:"delayMs,omitempty"`
	// Unreachable closes the connection without an answer.
	Unreachable bool `json:"unreachable,omitempty"`
	// Status answers the request; 0: it goes on.
	Status  int               `json:"status,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
	Raw     []byte            `json:"raw,omitzero"` // the bytes to answer, instead of Body
}

// FaultRequest replaces the fault of a service's proxy.
type FaultRequest struct {
	Service string `json:"service"`
	Fault   Fault  `json:"fault"`
}

// RedisRequest runs a command (Args) or reads the keys of a pattern.
type RedisRequest struct {
	Addr    string   `json:"addr"` // host:port
	Args    []string `json:"args,omitempty"`
	Pattern string   `json:"pattern,omitempty"`
}

// MaxRedisKeys is how many keys of a pattern are read.
const MaxRedisKeys = 200

// RedisResult has the keys found or, when there are none, the names of some others.
type RedisResult struct {
	Keys   []RedisKey `json:"keys,omitempty"`
	Others []string   `json:"others,omitempty"`
}

// RedisKey is a key and what it has: a string, a list (also for sets and sorted sets) or an object, for a hash.
type RedisKey struct {
	Name  string `json:"name"`
	Type  string `json:"type"`
	TTLMS int64  `json:"ttlMs"` // -1: it does not expire
	Value any    `json:"value,omitempty"`
}

// ActivityRequest asks whether the flow is doing something.
type ActivityRequest struct {
	Services []string `json:"services"` // those with a proxy
	Kafka    bool     `json:"kafka"`
}

// Activity says whether there is something going on now and how much happened until now: if Seen is the same later, nothing
// else did.
type Activity struct {
	Busy bool   `json:"busy"`
	Seen int64  `json:"seen"`
	Why  string `json:"why,omitempty"` // when it is busy
}

// ProxyActivity is the part of a proxy.
type ProxyActivity struct {
	Open int64 `json:"open"` // requests without a response yet
	Seen int64 `json:"seen"`
}

// SeededRequest asks for the tables that have rows.
type SeededRequest struct {
	Databases []string `json:"databases"`
}

// SeededResult has them by database URL.
type SeededResult struct {
	Tables map[string][]string `json:"tables"`
}
