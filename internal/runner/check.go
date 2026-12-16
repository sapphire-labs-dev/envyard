package runner

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// found is how many times what a check describes happened. When it is not enough, why says what there is instead.
type found struct {
	n    int
	vars jsonmatch.Vars // captured by the first one
	seen string         // the first one
	why  string
}

// add counts one more. The value is all of it, for "as $name".
func (f *found) add(st flowyard.Step, captured jsonmatch.Vars, value any) {
	if f.n++; f.n > 1 {
		return
	}
	f.seen = clip(jsonmatch.Text(value), maxSeen)
	f.vars = jsonmatch.Vars{}
	maps.Copy(f.vars, captured)
	if st.As != "" {
		f.vars[st.As] = value
	}
}

// check looks for what a Then describes, as if it were positive. From is what a metric had before the trigger.
// The error is for infrastructure problems (agent unreachable, bad SQL), which fail the scenario at once.
func (r *Runner) check(st flowyard.Step, resp *agentapi.HTTPResult, vars jsonmatch.Vars, from float64) (found, error) {
	st = st.Fill(vars)
	switch st.Kind {
	case flowyard.HTTPResponds:
		return checkResponse(st, resp, vars), nil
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
	case flowyard.RedisKey:
		return r.checkRedis(st, vars)
	case flowyard.HTTPPoll:
		return r.checkEndpoint(st, vars)
	case flowyard.Metrics:
		return r.checkMetric(st, from)
	}
	return found{}, fmt.Errorf("cannot check this instruction")
}

func checkResponse(st flowyard.Step, resp *agentapi.HTTPResult, vars jsonmatch.Vars) (got found) {
	if resp == nil {
		return found{why: "the trigger was not an HTTP call"}
	}
	if resp.Status != st.Status {
		return found{why: fmt.Sprintf("[%s] responded %d, expected %d: %s", st.Service, resp.Status, st.Status, short(resp.Body))}
	}
	why, captured := diff(st, resp.Headers, resp.Body, "response", vars)
	if why != "" {
		return found{why: why}
	}
	got.add(st, captured, text(resp.Body))
	return got
}

func (r *Runner) checkRequest(st flowyard.Step, vars jsonmatch.Vars) (got found, err error) {
	recs, err := r.records(st.Target)
	if err != nil {
		return got, err
	}
	var near []miss
	for _, rec := range recs {
		if rec.Method != st.Method || !samePath(st.Path, rec.Path) {
			continue
		}
		if rec.Caller != st.Service {
			near = append(near, miss{fmt.Sprintf("%s %s came from [%s], not [%s]", rec.Method, rec.Path, callerName(rec), st.Service),
				1 + distance(st, rec.RequestHeaders, rec.RequestBody, vars)})
			continue
		}
		if rec.RequestCut && st.HasBody {
			near = append(near, miss{fmt.Sprintf("%s %s has a body over 1 MB, which cannot be compared; check it without 'with'", rec.Method, rec.Path), farOff})
			continue
		}
		d, captured := diff(st, rec.RequestHeaders, rec.RequestBody, "request", vars)
		if d == "" {
			got.add(st, captured, text(rec.RequestBody))
			continue
		}
		near = append(near, miss{d, distance(st, rec.RequestHeaders, rec.RequestBody, vars)})
	}
	got.why = fmt.Sprintf("[%s] did not call [%s] with %s %s", st.Service, st.Target, st.Method, st.Path)
	if len(near) > 0 {
		got.why += "; " + closest(near, 3)
	} else {
		got.why += "; " + seen(recs)
	}
	return got, nil
}

func (r *Runner) checkMessage(st flowyard.Step, vars jsonmatch.Vars) (got found, err error) {
	msgs, err := r.messages(st)
	if err != nil {
		return got, err
	}
	var near []miss
	for _, m := range msgs {
		if m.Mocked || m.From == agentapi.AgentName {
			continue // Envyard published it, not the service
		}
		if m.From != "" && m.From != st.Service {
			near = append(near, miss{fmt.Sprintf("a message came from [%s], not [%s]", m.From, st.Service), 1 + distance(st, m.Headers, m.Value, vars)})
			continue
		}
		if m.Error != "" && st.HasBody {
			near = append(near, miss{"a message that cannot be read: " + m.Error, farOff})
			continue
		}
		d, captured := diff(st, m.Headers, m.Value, "message", vars)
		if d == "" {
			got.add(st, captured, text(m.Value))
			continue
		}
		near = append(near, miss{d, distance(st, m.Headers, m.Value, vars)})
	}
	msg := fmt.Sprintf("no matching message on (%s)", st.Topic)
	if len(near) == 0 {
		got.why = msg + "; nothing was published after the trigger"
	} else {
		got.why = fmt.Sprintf("%s; %d message(s) seen, %s", msg, len(near), closest(near, 1))
	}
	return got, nil
}

func (r *Runner) checkObject(st flowyard.Step, vars jsonmatch.Vars) (got found, err error) {
	objects, err := r.Agent.Objects(st.Bucket, st.Key)
	if err != nil {
		return got, err
	}
	var near []miss
	for _, o := range objects {
		if o.Mine {
			continue // Envyard wrote it, not the service
		}
		if o.Error != "" && st.HasBody {
			near = append(near, miss{o.Key + " cannot be compared: " + o.Error, farOff})
			continue
		}
		d, captured := objectDiff(st, o.Headers, o.Body, vars)
		if d == "" {
			got.add(st, captured, text(o.Body))
			continue
		}
		near = append(near, miss{o.Key + " " + d, distance(st, o.Headers, o.Body, vars)})
	}
	msg := fmt.Sprintf("no matching object on (%s/%s)", st.Bucket, st.Key)
	if len(near) == 0 {
		got.why = msg + "; nothing was written there after the trigger"
	} else {
		got.why = fmt.Sprintf("%s; %d object(s) seen, %s", msg, len(near), closest(near, 1))
	}
	return got, nil
}

func (r *Runner) checkDocuments(st flowyard.Step, vars jsonmatch.Vars) (got found, err error) {
	url, err := r.databaseURL(st.Service, infra.Mongo)
	if err != nil {
		return got, err
	}
	res, err := r.Agent.Mongo(agentapi.MongoRequest{URL: url, Collection: st.Collection,
		Document: jsonmatch.FillText(st.Document, vars)})
	if err != nil {
		return got, err
	}
	return rowsDiff(st, res.Documents, "document", vars), nil
}

func (r *Runner) checkRows(st flowyard.Step, vars jsonmatch.Vars) (got found, err error) {
	url, err := r.databaseURL(st.Service, st.Language)
	if err != nil {
		return got, err
	}
	res, err := r.Agent.SQL(agentapi.SQLRequest{URL: url, SQL: st.SQL, Query: true})
	if err != nil {
		return got, err
	}
	return rowsDiff(st, res.Rows, "row", vars), nil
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
func rowsDiff[T any](st flowyard.Step, rows []T, what string, vars jsonmatch.Vars) (got found) {
	if rows == nil {
		rows = []T{}
	}
	b, _ := json.Marshal(rows)
	actual, _ := jsonmatch.Decode(string(b))
	all := short(string(b))
	if !st.HasBody {
		if len(rows) == 0 {
			return found{why: "the query returned no " + what + "s"}
		}
		got.add(st, nil, actual)
		return got
	}
	body, _ := jsonmatch.Inside(st.Body)
	if _, one := body.(map[string]any); one {
		for _, row := range actual.([]any) {
			if d, captured := jsonmatch.MatchVars(st.Body, row, vars); len(d) == 0 {
				got.add(st, captured, row)
				return got
			}
		}
		return found{why: "no " + what + " matches; got " + all}
	}
	d, captured := jsonmatch.MatchVars(st.Body, actual, vars)
	if len(d) > 0 {
		return found{why: fmt.Sprintf("%ss differ: %s (got %s)", what, strings.Join(d, "; "), all)}
	}
	got.add(st, captured, actual)
	return got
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

// miss is something that happened and is not what a check describes: why, and how far it is from being it.
type miss struct {
	why string
	off int
}

// farOff is for what cannot be read.
const farOff = 1 << 20

// closest shows the misses with the fewest differences, up to a number of them.
func closest(all []miss, most int) string {
	slices.SortStableFunc(all, func(a, b miss) int { return a.off - b.off })
	lines := []string{"closest:"}
	for _, m := range all[:min(len(all), most)] {
		lines = append(lines, m.why)
	}
	return strings.Join(lines, "\n")
}

// distance is how many of the values that a step expects are not in a request, message or object.
func distance(st flowyard.Step, headers map[string]string, body string, vars jsonmatch.Vars) int {
	wrong, _ := jsonmatch.MatchMessage(st.Headers, false, nil, headers, "", "", st.Kind != flowyard.MessageOutput, vars)
	if !st.HasBody {
		return len(wrong)
	}
	actual, err := jsonmatch.Decode(body)
	if err != nil {
		actual = body
	}
	return len(wrong) + jsonmatch.Distance(st.Body, actual, vars)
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

func short(s string) string { return clip(s, 300) }

// maxSeen is a limit for what a line got, in bytes.
const maxSeen = 4000

func clip(s string, limit int) string {
	s = strings.TrimSpace(s)
	if len(s) > limit {
		return strings.ToValidUTF8(s[:limit-3], "") + "..."
	}
	return s
}
