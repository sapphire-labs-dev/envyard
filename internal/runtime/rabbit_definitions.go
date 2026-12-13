package runtime

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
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

// amqpTable converts arguments that came from JSON.
func amqpTable(m map[string]any) amqp.Table {
	out := amqp.Table{}
	for k, v := range m {
		out[k] = amqpValue(v)
	}
	return out
}

func amqpValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		return amqpTable(t)
	case []any:
		out := make([]any, len(t))
		for i, v := range t {
			out[i] = amqpValue(v)
		}
		return out
	case json.Number:
		if n, err := t.Int64(); err == nil {
			return n
		}
		f, _ := t.Float64()
		return f
	}
	return v
}

func (d *Definitions) declare(ch *amqp.Channel) error {
	for _, e := range d.Exchanges {
		if e.Name == "" || strings.HasPrefix(e.Name, "amq.") {
			continue // RabbitMQ has them already
		}
		err := ch.ExchangeDeclare(e.Name, cmp.Or(e.Type, "direct"), e.Durable, e.AutoDelete, e.Internal, false, amqpTable(e.Arguments))
		if err != nil {
			return fmt.Errorf("exchange %s: %w", e.Name, err)
		}
	}
	for _, q := range d.Queues {
		args := amqpTable(q.Arguments)
		if _, ok := args["x-queue-type"]; !ok && q.Type != "" && q.Type != "classic" {
			args["x-queue-type"] = q.Type
		}
		if _, err := ch.QueueDeclare(q.Name, q.Durable, q.AutoDelete, false, false, args); err != nil {
			return fmt.Errorf("queue %s: %w", q.Name, err)
		}
	}
	for _, b := range d.Bindings {
		if b.Source == "" {
			continue // every queue is already bound to the default exchange
		}
		bind := ch.QueueBind
		if b.Kind == "exchange" {
			bind = ch.ExchangeBind
		}
		if err := bind(b.Destination, b.RoutingKey, b.Source, false, amqpTable(b.Arguments)); err != nil {
			return fmt.Errorf("binding of %s to %s: %w", b.Destination, b.Source, err)
		}
	}
	return nil
}

// handleDefinitions runs before the services do. RabbitMQ just became ready: it may take a moment to answer.
func (a *Agent) handleDefinitions(w http.ResponseWriter, r *http.Request) {
	var d Definitions
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
	defer cancel()
	conn, err := a.rabbitDial()
	for err != nil {
		select {
		case <-ctx.Done():
			fail(w, http.StatusBadGateway, fmt.Errorf("rabbitmq: %w", err))
			return
		case <-time.After(300 * time.Millisecond):
		}
		conn, err = a.rabbitDial()
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err == nil {
		err = d.declare(ch)
	}
	if err != nil {
		fail(w, http.StatusBadGateway, fmt.Errorf("rabbitmq: %w", err))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
