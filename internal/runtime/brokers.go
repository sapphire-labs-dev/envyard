package runtime

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// broker is what RabbitMQ and SQS have in common for the scenarios.
type broker struct {
	send     func(context.Context, agentapi.ProduceAction) error
	mark     func(context.Context) error // messages only returns what comes after it
	messages func(context.Context) ([]agentapi.Message, error)
}

func (a *Agent) broker(name string) (broker, bool) {
	switch name {
	case model.RabbitMQ:
		return broker{a.rabbitSend, a.rabbitMark, a.rabbitMessages}, true
	case model.SQS:
		return broker{a.sqsSend, a.sqsMark, a.sqsMessages}, true
	}
	return broker{}, false
}

// brokerCall is the common part of the handlers of /brokers/{broker}/...
func (a *Agent) brokerCall(do func(context.Context, broker, *http.Request) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("broker")
		b, ok := a.broker(name)
		if !ok {
			fail(w, http.StatusNotFound, fmt.Errorf("unknown broker %s", name))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		res, err := do(ctx, b, r)
		if err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("%s: %w", name, err))
			return
		}
		writeJSON(w, http.StatusOK, res)
	}
}

func brokerSend(ctx context.Context, b broker, r *http.Request) (any, error) {
	var act agentapi.ProduceAction
	if err := decode(r, &act); err != nil {
		return nil, err
	}
	if err := b.send(ctx, act); err != nil {
		return nil, fmt.Errorf("message for (%s): %w", act.Topic, err)
	}
	return struct{}{}, nil
}

func brokerMark(ctx context.Context, b broker, _ *http.Request) (any, error) {
	return struct{}{}, b.mark(ctx)
}

// brokerMessages returns everything published since the mark, with the service that did it.
func (a *Agent) brokerMessages(ctx context.Context, b broker, _ *http.Request) (any, error) {
	msgs, err := b.messages(ctx)
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return []agentapi.Message{}, nil
	}
	if pods, err := a.pods(ctx); err == nil { // without them, who published is unknown
		byIP := map[string]string{}
		for _, p := range pods {
			byIP[p.ip] = p.service
		}
		for i := range msgs {
			msgs[i].From = byIP[msgs[i].FromIP]
		}
	}
	return msgs, nil
}
