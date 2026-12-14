package ui

import (
	"os"
	"slices"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// routes knows which exchanges send messages to each RabbitMQ queue: what the definitions files of the workspace and the
// "from" of the consumers say. The queues that a service binds in its code, without a "from", are not known.
type routes struct {
	types     map[string]string                   // exchange -> type
	bindings  map[string][]agentapi.RabbitBinding // exchange -> its bindings
	published []string                            // the "exchange/key" addresses of the workspace; * is any text
}

func routesOf(lw *model.LoadedWorkspace) *routes {
	r := &routes{bindings: map[string][]agentapi.RabbitBinding{},
		types: map[string]string{"amq.direct": "direct", "amq.topic": "topic", "amq.fanout": "fanout", "amq.headers": "headers", "amq.match": "headers"}}
	for _, name := range lw.Names() {
		s := lw.Services[name]
		for _, e := range s.Manifest.Provides.Events {
			if strings.Contains(e.RabbitMQ, "/") && !slices.Contains(r.published, e.RabbitMQ) {
				r.published = append(r.published, e.RabbitMQ)
			}
		}
		file := s.Manifest.Requires.Infra[model.RabbitMQ].Definitions
		if file == "" {
			continue
		}
		b, err := os.ReadFile(s.Resolve(file))
		if err != nil {
			continue // load.Validate reports it
		}
		d, err := agentapi.ParseDefinitions(b)
		if err != nil {
			continue
		}
		for _, e := range d.Exchanges {
			r.types[e.Name] = e.Type
		}
		for _, b := range d.Bindings {
			r.bindings[b.Source] = append(r.bindings[b.Source], b)
		}
	}
	return r
}

// feeds lists the addresses whose messages reach the queue that c reads.
func (r *routes) feeds(c model.Consumption) []addressView {
	out := []addressView{}
	if c.RabbitMQ == "" {
		return out
	}
	declared := false
	for _, address := range r.published {
		exchange, key, _ := strings.Cut(address, "/")
		from := c.From != "" && overlap(anyText(address), anyText(c.From))
		declared = declared || from
		if from || r.reaches(exchange, key, c.RabbitMQ, map[string]bool{}) {
			out = append(out, addressView{model.RabbitMQ, address})
		}
	}
	if c.From != "" && !declared { // nobody in the workspace publishes it
		out = append(out, addressView{model.RabbitMQ, c.From})
	}
	return out
}

func (r *routes) reaches(exchange, key, queue string, seen map[string]bool) bool {
	if seen[exchange] {
		return false
	}
	seen[exchange] = true
	for _, b := range r.bindings[exchange] {
		if !bindingTakes(r.types[exchange], b.RoutingKey, key) {
			continue
		}
		if b.Kind == "exchange" {
			if r.reaches(b.Destination, key, queue, seen) {
				return true
			}
		} else if b.Destination == queue {
			return true
		}
	}
	return false
}

// bindingTakes says whether a binding may take messages with this key, where * is any text. The bindings of a fanout
// exchange take everything; those of a headers one depend on the headers, so they may.
func bindingTakes(exchangeType, binding, key string) bool {
	switch exchangeType {
	case "fanout", "headers":
		return true
	case "topic":
		return slices.ContainsFunc(topicPatterns(binding), func(p []rune) bool { return overlap(p, anyText(key)) })
	}
	return overlap([]rune(binding), anyText(key))
}

// In a pattern, these stand for any text and for any text without dots.
const (
	anything = rune(-1)
	oneWord  = rune(-2)
)

func anyText(s string) []rune {
	out := []rune(s)
	for i, c := range out {
		if c == '*' {
			out[i] = anything
		}
	}
	return out
}

// topicPatterns translates the binding key of a topic exchange, where * is one word and # is zero or more: with a #
// there are two patterns, as "a.#" takes both "a" and "a.b".
func topicPatterns(binding string) [][]rune {
	patterns := [][][]rune{nil}
	for _, word := range strings.Split(binding, ".") {
		switch word {
		case "*":
			for i := range patterns {
				patterns[i] = append(patterns[i], []rune{oneWord})
			}
		case "#":
			for _, p := range patterns {
				patterns = append(patterns, append(slices.Clone(p), []rune{anything}))
			}
		default:
			for i := range patterns {
				patterns[i] = append(patterns[i], []rune(word))
			}
		}
	}
	out := make([][]rune, len(patterns))
	for i, words := range patterns {
		for j, w := range words {
			if j > 0 {
				out[i] = append(out[i], '.')
			}
			out[i] = append(out[i], w...)
		}
	}
	return out
}

// overlap says whether some text matches both patterns.
func overlap(a, b []rune) bool {
	// ok[j]: a[i:] and b[j:] have a text in common
	next := make([]bool, len(b)+1)
	for i := len(a); i >= 0; i-- {
		ok := make([]bool, len(b)+1)
		for j := len(b); j >= 0; j-- {
			switch {
			case i == len(a) && j == len(b):
				ok[j] = true
			case i < len(a) && a[i] < 0 && next[j], j < len(b) && b[j] < 0 && ok[j+1]: // it stands for nothing more
				ok[j] = true
			case i == len(a) || j == len(b):
			case a[i] < 0 && b[j] < 0: // covered above: one of them ends first
			case a[i] < 0:
				ok[j] = (a[i] == anything || b[j] != '.') && ok[j+1]
			case b[j] < 0:
				ok[j] = (b[j] == anything || a[i] != '.') && next[j]
			default:
				ok[j] = a[i] == b[j] && next[j+1]
			}
		}
		next = ok
	}
	return next[0]
}
