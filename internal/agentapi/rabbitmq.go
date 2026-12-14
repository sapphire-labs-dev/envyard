package agentapi

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// Definitions is the part of a RabbitMQ definitions file that Envyard creates.
type Definitions struct {
	Exchanges []RabbitExchange `json:"exchanges"`
	Queues    []RabbitQueue    `json:"queues"`
	Bindings  []RabbitBinding  `json:"bindings"`
}

// RabbitExchange is an exchange of a definitions file.
type RabbitExchange struct {
	Name       string         `json:"name"`
	VHost      string         `json:"vhost,omitempty"`
	Type       string         `json:"type"`
	Durable    bool           `json:"durable"`
	AutoDelete bool           `json:"auto_delete"`
	Internal   bool           `json:"internal"`
	Arguments  map[string]any `json:"arguments,omitempty"`
}

// RabbitQueue is a queue of a definitions file.
type RabbitQueue struct {
	Name       string         `json:"name"`
	VHost      string         `json:"vhost,omitempty"`
	Type       string         `json:"type,omitempty"`
	Durable    bool           `json:"durable"`
	AutoDelete bool           `json:"auto_delete"`
	Arguments  map[string]any `json:"arguments,omitempty"`
}

// RabbitBinding is a binding of a definitions file.
type RabbitBinding struct {
	VHost       string         `json:"vhost,omitempty"`
	Source      string         `json:"source"`
	Destination string         `json:"destination"`
	Kind        string         `json:"destination_type"` // "queue" or "exchange"
	RoutingKey  string         `json:"routing_key"`
	Arguments   map[string]any `json:"arguments,omitempty"`
}

// ParseDefinitions reads a definitions file. Only the default virtual host is supported.
func ParseDefinitions(b []byte) (*Definitions, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var d Definitions
	if err := dec.Decode(&d); err != nil {
		return nil, err
	}
	var vhosts []string
	for _, e := range d.Exchanges {
		vhosts = append(vhosts, e.VHost)
	}
	for _, q := range d.Queues {
		vhosts = append(vhosts, q.VHost)
	}
	for _, b := range d.Bindings {
		vhosts = append(vhosts, b.VHost)
	}
	for _, v := range vhosts {
		if v != "" && v != "/" {
			return nil, fmt.Errorf("virtual host '%s': only '/' is supported", v)
		}
	}
	return &d, nil
}
