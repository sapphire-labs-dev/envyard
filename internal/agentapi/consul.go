package agentapi

import (
	"encoding/json"
	"fmt"
)

// ConsulPort is where the agent answers as Consul.
const ConsulPort = 8500

// ConsulService is a service of the flow as others find it in Consul.
type ConsulService struct {
	Service string `json:"service"` // its host in the cluster, which is its proxy
	Port    int    `json:"port"`
	Name    string `json:"name"` // in Consul

	Tags []string `json:"tags,omitempty"`
}

// ConsulRequest has the keys of Consul when a flow starts, with their values.
type ConsulRequest struct {
	KV map[string][]byte `json:"kv"`
}

// ParseKV reads what "consul kv export" writes.
func ParseKV(b []byte) (map[string][]byte, error) {
	var entries []struct {
		Key   string `json:"key"`
		Value []byte `json:"value"`
	}
	if err := json.Unmarshal(b, &entries); err != nil {
		return nil, err
	}
	out := map[string][]byte{}
	for _, e := range entries {
		if e.Key == "" {
			return nil, fmt.Errorf("an entry has no key")
		}
		out[e.Key] = e.Value
	}
	return out, nil
}
