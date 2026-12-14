package runner

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// check evaluates one Then as if it were positive: "" means what it describes happened.
// Then it also returns the variables it captured.
// The error is for infrastructure problems (agent unreachable, bad SQL), which fail the scenario at once.
func (r *Runner) check(st flowyard.Step, resp *agentapi.HTTPResult, vars jsonmatch.Vars) (string, jsonmatch.Vars, error) {
	switch st.Kind {
	case flowyard.HTTPResponds:
		msg, captured := checkResponse(st, resp, vars)
		return msg, captured, nil
	case flowyard.HTTPRequest:
		return r.checkRequest(st, vars)
	case flowyard.MessageOutput:
		return r.checkMessage(st, vars)
	case flowyard.S3Output:
		return r.checkObject(st, vars)
	case flowyard.MongoQuery:
		return r.checkDocuments(st, vars)
	case flowyard.SQLQuery:
		return r.checkRows(st, vars)
	}
	return "", nil, fmt.Errorf("cannot check this instruction")
}

func checkResponse(st flowyard.Step, resp *agentapi.HTTPResult, vars jsonmatch.Vars) (string, jsonmatch.Vars) {
	if resp == nil {
		return "the trigger was not an HTTP call", nil
	}
	if resp.Status != st.Status {
		return fmt.Sprintf("[%s] responded %d, expected %d: %s", st.Service, resp.Status, st.Status, short(resp.Body)), nil
	}
	return diff(st, resp.Headers, resp.Body, "response", vars)
}

func (r *Runner) checkRequest(st flowyard.Step, vars jsonmatch.Vars) (string, jsonmatch.Vars, error) {
	recs, err := r.Agent.Records(st.Target)
	if err != nil {
		return "", nil, err
	}
	var near []string
	for _, rec := range recs {
		if rec.Method != st.Method || !samePath(st.Path, rec.Path) {
			continue
		}
		if rec.Caller != st.Service {
			near = append(near, fmt.Sprintf("%s %s came from [%s], not [%s]", rec.Method, rec.Path, callerName(rec), st.Service))
			continue
		}
		if rec.RequestCut && st.HasBody {
			near = append(near, fmt.Sprintf("%s %s has a body over 1 MB, which cannot be compared; check it without 'with'", rec.Method, rec.Path))
			continue
		}
		d, captured := diff(st, rec.RequestHeaders, rec.RequestBody, "request", vars)
		if d == "" {
			return "", captured, nil
		}
		near = append(near, d)
	}
	msg := fmt.Sprintf("[%s] did not call [%s] with %s %s", st.Service, st.Target, st.Method, st.Path)
	if len(near) > 0 {
		return msg + "; closest:\n" + strings.Join(near, "\n"), nil, nil
	}
	return msg + "; " + seen(recs), nil, nil
}

func (r *Runner) checkMessage(st flowyard.Step, vars jsonmatch.Vars) (string, jsonmatch.Vars, error) {
	msgs, err := r.messages(st)
	if err != nil {
		return "", nil, err
	}
	var near []string
	for _, m := range msgs {
		if m.Mocked || m.From == agentapi.AgentName {
			continue // Envyard published it, not the service
		}
		if m.From != "" && m.From != st.Service {
			near = append(near, fmt.Sprintf("a message came from [%s], not [%s]", m.From, st.Service))
			continue
		}
		if m.Error != "" && st.HasBody {
			near = append(near, "a message that cannot be read: "+m.Error)
			continue
		}
		d, captured := diff(st, m.Headers, m.Value, "message", vars)
		if d == "" {
			return "", captured, nil
		}
		near = append(near, d)
	}
	msg := fmt.Sprintf("no matching message on (%s)", st.Topic)
	if len(near) == 0 {
		return msg + "; nothing was published after the trigger", nil, nil
	}
	return fmt.Sprintf("%s; %d message(s) seen, closest:\n%s", msg, len(near), near[0]), nil, nil
}

func (r *Runner) checkObject(st flowyard.Step, vars jsonmatch.Vars) (string, jsonmatch.Vars, error) {
	objects, err := r.Agent.Objects(st.Bucket, st.Key)
	if err != nil {
		return "", nil, err
	}
	var near []string
	for _, o := range objects {
		if o.Mine {
			continue // Envyard wrote it, not the service
		}
		if o.Error != "" && st.HasBody {
			near = append(near, o.Key+" cannot be compared: "+o.Error)
			continue
		}
		d, captured := objectDiff(st, o.Headers, o.Body, vars)
		if d == "" {
			return "", captured, nil
		}
		near = append(near, o.Key+" "+d)
	}
	msg := fmt.Sprintf("no matching object on (%s/%s)", st.Bucket, st.Key)
	if len(near) == 0 {
		return msg + "; nothing was written there after the trigger", nil, nil
	}
	return fmt.Sprintf("%s; %d object(s) seen, closest:\n%s", msg, len(near), near[0]), nil, nil
}

func (r *Runner) checkDocuments(st flowyard.Step, vars jsonmatch.Vars) (string, jsonmatch.Vars, error) {
	url, err := r.databaseURL(st.Service, infra.Mongo)
	if err != nil {
		return "", nil, err
	}
	res, err := r.Agent.Mongo(agentapi.MongoRequest{URL: url, Collection: st.Collection,
		Document: jsonmatch.FillText(st.Document, vars)})
	if err != nil {
		return "", nil, err
	}
	d, captured := rowsDiff(st, res.Documents, "document", vars)
	return d, captured, nil
}

func (r *Runner) checkRows(st flowyard.Step, vars jsonmatch.Vars) (string, jsonmatch.Vars, error) {
	url, err := r.databaseURL(st.Service, st.Language)
	if err != nil {
		return "", nil, err
	}
	res, err := r.Agent.SQL(agentapi.SQLRequest{URL: url, SQL: st.SQL, Query: true})
	if err != nil {
		return "", nil, err
	}
	d, captured := rowsDiff(st, res.Rows, "row", vars)
	return d, captured, nil
}

// violation says what happened and must not.
func violation(st flowyard.Step) string {
	switch st.Kind {
	case flowyard.HTTPRequest:
		return fmt.Sprintf("[%s] called [%s] with %s %s, but the scenario says it must not", st.Service, st.Target, st.Method, st.Path)
	case flowyard.S3Output:
		return fmt.Sprintf("[%s] wrote (%s/%s), but the scenario says it must not", st.Service, st.Bucket, st.Key)
	default:
		return fmt.Sprintf("[%s] published to (%s), but the scenario says it must not", st.Service, st.Topic)
	}
}

// messages returns what was published, after the trigger, to the topic or queue of a step.
func (r *Runner) messages(st flowyard.Step) ([]agentapi.Message, error) {
	if st.Broker == model.Kafka {
		return r.Agent.Messages(st.Topic)
	}
	all, err := r.Agent.Sent(st.Broker)
	return slices.DeleteFunc(all, func(m agentapi.Message) bool { return !model.Matches(st.Topic, m.Topic) }), err
}

// rowsDiff compares query rows: [..] must match the rows in order; {..} must match one of them;
// without 'with', at least one row is expected. What is the name of a row.
func rowsDiff[T any](st flowyard.Step, rows []T, what string, vars jsonmatch.Vars) (string, jsonmatch.Vars) {
	if rows == nil {
		rows = []T{}
	}
	b, _ := json.Marshal(rows)
	actual, _ := jsonmatch.Decode(string(b))
	got := short(string(b))
	if !st.HasBody {
		if len(rows) == 0 {
			return "the query returned no " + what + "s", nil
		}
		return "", nil
	}
	if _, one := st.Body.(map[string]any); one {
		for _, row := range actual.([]any) {
			if d, captured := jsonmatch.MatchVars(st.Body, row, vars); len(d) == 0 {
				return "", captured
			}
		}
		return "no " + what + " matches; got " + got, nil
	}
	d, captured := jsonmatch.MatchVars(st.Body, actual, vars)
	if len(d) > 0 {
		return fmt.Sprintf("%ss differ: %s (got %s)", what, strings.Join(d, "; "), got), nil
	}
	return "", captured
}

// diff compares the headers and the JSON of a step with a request, response or message (what).
func diff(st flowyard.Step, headers map[string]string, body, what string, vars jsonmatch.Vars) (string, jsonmatch.Vars) {
	http := st.Kind != flowyard.MessageOutput
	d, captured := jsonmatch.MatchMessage(st.Headers, st.HasBody, st.Body, headers, body, "the body", http, vars)
	if len(d) > 0 {
		return fmt.Sprintf("%s differs: %s (got %s)", what, strings.Join(d, "; "), short(body)), nil
	}
	return "", captured
}

// objectDiff is diff for S3 objects. When the step expects text, the content is compared as text.
func objectDiff(st flowyard.Step, headers map[string]string, body string, vars jsonmatch.Vars) (string, jsonmatch.Vars) {
	content := body
	if _, text := st.Body.(string); text {
		b, _ := json.Marshal(body)
		content = string(b)
	}
	d, captured := jsonmatch.MatchMessage(st.Headers, st.HasBody, st.Body, headers, content, "the content", true, vars)
	if len(d) > 0 {
		return fmt.Sprintf("differs: %s (got %s)", strings.Join(d, "; "), short(body)), nil
	}
	return "", captured
}

func samePath(expected, actual string) bool { return agentapi.PathMatches(expected, actual) }

func callerName(rec agentapi.Record) string {
	if rec.Caller == "" {
		return "unknown " + rec.RemoteIP
	}
	return rec.Caller
}

func seen(recs []agentapi.Record) string {
	if len(recs) == 0 {
		return "it received no requests after the trigger"
	}
	var parts []string
	for _, r := range recs {
		parts = append(parts, fmt.Sprintf("%s %s from [%s]", r.Method, r.Path, callerName(r)))
	}
	return "it received: " + strings.Join(parts, ", ")
}

func short(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 300 {
		return s[:297] + "..."
	}
	return s
}
