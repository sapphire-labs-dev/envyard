package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// rabbitState is what was published to RabbitMQ since the last mark. RabbitMQ has no way to look at a queue without
// taking its messages, so the agent reads the copies that its tracer makes of everything that is published.
type rabbitState struct {
	mu    sync.Mutex
	conn  *amqp.Connection
	ch    *amqp.Channel
	msgs  []agentapi.Message
	syncs map[string]chan struct{}
	n     int
	lost  error // the connection broke after the last mark: messages may be missing
}

const (
	traceExchange = "amq.rabbitmq.trace"
	syncKey       = "envyard.sync."
)

func (a *Agent) rabbitDial() (*amqp.Connection, error) {
	if a.Rabbit == "" {
		return nil, errors.New("there is no rabbitmq in this flow")
	}
	return amqp.DialConfig(a.Rabbit, amqp.Config{Dial: amqp.DefaultDial(10 * time.Second), Heartbeat: 10 * time.Second,
		Properties: amqp.Table{"connection_name": agentapi.AgentName}})
}

// observe starts reading the copies, unless it already is. It needs mu.
func (a *Agent) observe() error {
	s := &a.rabbit
	if s.conn != nil && !s.conn.IsClosed() {
		return nil
	}
	conn, err := a.rabbitDial()
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return err
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err == nil {
		err = ch.QueueBind(q.Name, "publish.#", traceExchange, false, nil)
	}
	var copies <-chan amqp.Delivery
	if err == nil {
		copies, err = ch.Consume(q.Name, "", true, true, false, false, nil)
	}
	if err != nil {
		conn.Close()
		return err
	}
	s.conn, s.ch, s.syncs = conn, ch, map[string]chan struct{}{}
	go func() {
		for d := range copies {
			m, key := tracedMessage(d)
			s.mu.Lock()
			if done, ok := s.syncs[key]; ok {
				close(done)
				delete(s.syncs, key)
			} else {
				s.msgs = append(s.msgs, m)
			}
			s.mu.Unlock()
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.conn == conn {
			s.lost = errors.New("the connection with RabbitMQ was lost during the scenario")
		}
	}()
	return nil
}

// rabbitSync returns after the copies of everything published until now have arrived.
func (a *Agent) rabbitSync(ctx context.Context) error {
	s := &a.rabbit
	s.mu.Lock()
	if err := a.observe(); err != nil {
		s.mu.Unlock()
		return err
	}
	s.n++
	key, done := fmt.Sprint(syncKey, s.n), make(chan struct{})
	s.syncs[key] = done
	ch := s.ch
	s.mu.Unlock()
	if err := ch.PublishWithContext(ctx, "", key, false, false, amqp.Publishing{}); err != nil {
		return err
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return errors.New("RabbitMQ does not copy the messages to the agent (is its tracing on?)")
	}
}

// rabbitMark makes rabbitMessages return only what is published from now on.
func (a *Agent) rabbitMark(ctx context.Context) error {
	if err := a.rabbitSync(ctx); err != nil {
		return err
	}
	a.rabbit.mu.Lock()
	defer a.rabbit.mu.Unlock()
	a.rabbit.msgs, a.rabbit.lost = nil, nil
	return nil
}

func (a *Agent) rabbitMessages(ctx context.Context) ([]agentapi.Message, error) {
	if err := a.rabbitSync(ctx); err != nil {
		return nil, err
	}
	a.rabbit.mu.Lock()
	defer a.rabbit.mu.Unlock()
	return append([]agentapi.Message{}, a.rabbit.msgs...), a.rabbit.lost
}

// tracedMessage reads a copy made by the tracer: the body is the one of the message, and everything else about it is
// in the headers. The routing key comes apart too.
func tracedMessage(d amqp.Delivery) (agentapi.Message, string) {
	m := agentapi.Message{Value: headerText(d.Body), Headers: map[string]string{}, Time: time.Now()}
	exchange, _ := d.Headers["exchange_name"].(string)
	key := ""
	if keys, _ := d.Headers["routing_keys"].([]any); len(keys) > 0 {
		key, _ = keys[0].(string)
	}
	m.Topic = rabbitAddress(exchange, key)
	if c, ok := d.Headers["connection"].(string); ok { // "10.0.0.1:5000 -> 10.0.0.2:5672"
		from, _, _ := strings.Cut(c, " -> ")
		m.FromIP, _, _ = net.SplitHostPort(strings.TrimSpace(from))
	}
	props, _ := d.Headers["properties"].(amqp.Table)
	if hs, ok := props["headers"].(amqp.Table); ok {
		for k, v := range hs {
			m.Headers[k] = amqpText(v)
		}
	}
	for k, v := range props {
		if k != "headers" {
			m.Headers[strings.ReplaceAll(k, "_", "-")] = amqpText(v)
		}
	}
	return m, key
}

// rabbitAddress names an exchange and a routing key as scenarios do.
func rabbitAddress(exchange, key string) string {
	if exchange == "" {
		return key
	}
	return exchange + "/" + key
}

func splitRabbitAddress(a string) (exchange, key string) {
	if exchange, key, ok := strings.Cut(a, "/"); ok {
		return exchange, key
	}
	return "", a
}

// amqpText is a header or property as scenarios see it.
func amqpText(v any) string {
	switch t := v.(type) {
	case string:
		return headerText([]byte(t))
	case []byte:
		return headerText(t)
	case time.Time:
		return t.UTC().Format(time.RFC3339)
	case amqp.Table, []any:
		if b, err := json.Marshal(t); err == nil {
			return string(b)
		}
	}
	return fmt.Sprint(v)
}

// rabbitPublishing turns the headers of a scenario into properties, for the names that are one, and headers.
func rabbitPublishing(act agentapi.ProduceAction) amqp.Publishing {
	p := amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: agentapi.Content(act.Value, act.Raw), Headers: amqp.Table{}}
	props := map[string]*string{"content-type": &p.ContentType, "content-encoding": &p.ContentEncoding,
		"correlation-id": &p.CorrelationId, "reply-to": &p.ReplyTo, "expiration": &p.Expiration,
		"message-id": &p.MessageId, "type": &p.Type, "app-id": &p.AppId}
	for k, v := range act.Headers {
		switch field, ok := props[k]; {
		case ok:
			*field = string(headerBytes(v))
		case strings.HasPrefix(v, agentapi.BinaryPrefix):
			p.Headers[k] = headerBytes(v)
		default:
			p.Headers[k] = v
		}
	}
	return p
}

// rabbitSend publishes a message and fails when no queue receives it: the service that should is not ready, or the
// scenario has the wrong name.
func (a *Agent) rabbitSend(ctx context.Context, act agentapi.ProduceAction) error {
	conn, err := a.rabbitDial()
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := ch.Confirm(false); err != nil {
		return err
	}
	returned := ch.NotifyReturn(make(chan amqp.Return, 1))
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	exchange, key := splitRabbitAddress(act.Topic)
	confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, exchange, key, true, false, rabbitPublishing(act))
	if err != nil {
		return err
	}
	select {
	case e := <-closed:
		if e != nil && e.Code == amqp.NotFound {
			return fmt.Errorf("exchange '%s' does not exist: neither a service of the flow nor a definitions file declares it", exchange)
		}
		if e == nil {
			return errors.New("the channel was closed")
		}
		return e
	case <-confirm.Done():
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case r, ok := <-returned: // RabbitMQ sends it before the confirmation
		switch {
		case !ok:
		case r.ReplyCode != amqp.NoRoute:
			return errors.New(r.ReplyText)
		case exchange == "":
			return fmt.Errorf("queue '%s' does not exist", key)
		default:
			return fmt.Errorf("no queue is bound to exchange '%s' for routing key '%s'", exchange, key)
		}
	default:
	}
	if !confirm.Acked() {
		return errors.New("RabbitMQ refused the message")
	}
	return nil
}

// handleRabbitConsumers tells which queues nobody reads yet.
func (a *Agent) handleRabbitConsumers(w http.ResponseWriter, r *http.Request) {
	var req agentapi.ConsumersRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	conn, err := a.rabbitDial()
	if err != nil {
		fail(w, http.StatusBadGateway, fmt.Errorf("rabbitmq: %w", err))
		return
	}
	defer conn.Close()
	var res agentapi.ConsumersResult
	for _, c := range req.Consumers {
		ch, err := conn.Channel() // an error closes it
		if err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("rabbitmq: %w", err))
			return
		}
		q, err := ch.QueueDeclarePassive(c.Topic, false, false, false, false, nil)
		var e *amqp.Error
		switch {
		case errors.As(err, &e) && e.Code == amqp.ResourceLocked: // exclusive: whoever declared it reads it
		case errors.As(err, &e) && e.Code == amqp.NotFound:
			res.Pending = append(res.Pending, fmt.Sprintf("queue %s, which %s reads, does not exist", c.Topic, c.Service))
		case err != nil:
			fail(w, http.StatusBadGateway, fmt.Errorf("rabbitmq: %w", err))
			return
		case q.Consumers == 0:
			res.Pending = append(res.Pending, fmt.Sprintf("%s is not reading queue %s", c.Service, c.Topic))
		}
		_ = ch.Close()
	}
	writeJSON(w, http.StatusOK, res)
}

// rabbitPurge removes what waits in the queues.
func (a *Agent) rabbitPurge(queues []string) error {
	conn, err := a.rabbitDial()
	if err != nil {
		return err
	}
	defer conn.Close()
	for _, q := range queues {
		ch, err := conn.Channel()
		if err != nil {
			return err
		}
		_, err = ch.QueuePurge(q, false)
		var e *amqp.Error
		if err != nil && (!errors.As(err, &e) || (e.Code != amqp.NotFound && e.Code != amqp.ResourceLocked)) {
			return fmt.Errorf("queue %s: %w", q, err)
		}
		_ = ch.Close()
	}
	return nil
}
