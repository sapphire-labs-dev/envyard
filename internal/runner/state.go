package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

// perform does a line that is not a check after a When: an action, a restart or a Wait until. What it captures goes to
// the variables. It returns what it got.
func (r *Runner) perform(ctx context.Context, st flowyard.Step, timeout time.Duration, vars jsonmatch.Vars) (string, error) {
	if st.Role == flowyard.Expectation {
		return r.waitUntil(ctx, st, timeout, vars)
	}
	if st.Kind == flowyard.Restart {
		return "", r.restart(ctx, ready(st, vars))
	}
	res, err := r.act(st, timeout, vars)
	if err != nil || res == nil {
		return "", err
	}
	if res.Status >= 400 {
		err = fmt.Errorf("%s %s answered %d: %s", st.Method, st.Path, res.Status, short(res.Body))
	}
	return answer(res), err
}

// answer is an HTTP response, for people.
func answer(res *agentapi.HTTPResult) string {
	return clip(fmt.Sprintf("%d %s", res.Status, res.Body), maxSeen)
}

func (r *Runner) waitUntil(ctx context.Context, st flowyard.Step, timeout time.Duration, vars jsonmatch.Vars) (string, error) {
	deadline := time.Now().Add(timeout)
	for {
		got, err := r.check(st, nil, vars, 0)
		if err != nil {
			return "", err
		}
		if got.n >= st.Min {
			for v, value := range got.vars {
				vars[v] = value
			}
			return got.seen, nil
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("after %s, %s", timeout, got.why)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(r.Poll):
		}
	}
}

func (r *Runner) restart(ctx context.Context, st flowyard.Step) error {
	if r.Restart == nil {
		return fmt.Errorf("[%s] cannot be restarted here", st.Service)
	}
	env := map[string]*string{}
	if changes, ok := st.Body.(map[string]any); ok {
		for k, v := range changes {
			if v == nil {
				env[k] = nil
				continue
			}
			text := jsonmatch.Text(v)
			env[k] = &text
		}
	}
	return r.Restart(ctx, st.Service, env)
}

// ready is an action with the values of its variables.
func ready(st flowyard.Step, vars jsonmatch.Vars) flowyard.Step {
	st = st.Fill(vars)
	st.Body = jsonmatch.Fill(st.Body, vars)
	if st.From != "" {
		body := clone(vars[st.From])
		if changes, ok := st.Body.(map[string]any); ok {
			body = merge(body, changes)
		}
		for _, path := range st.Without {
			remove(body, strings.Split(path, "."))
		}
		st.Body = body
	}
	if len(st.Headers) > 0 {
		headers := map[string]string{}
		for k, v := range st.Headers {
			headers[k] = jsonmatch.Text(jsonmatch.Fill(v, vars))
		}
		st.Headers = headers
	}
	return st
}

// clone copies a JSON value: the changes are for one message, not for the variable.
func clone(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = clone(e)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = clone(e)
		}
		return out
	}
	return v
}

// merge puts the changes over a value, field by field; a list is replaced as a whole.
func merge(v any, changes map[string]any) any {
	fields, ok := v.(map[string]any)
	if !ok {
		return changes
	}
	for k, change := range changes {
		if inner, ok := change.(map[string]any); ok {
			fields[k] = merge(fields[k], inner)
		} else {
			fields[k] = change
		}
	}
	return fields
}

// remove takes a field away. In a list, from all of its elements.
func remove(v any, path []string) {
	switch t := v.(type) {
	case []any:
		for _, e := range t {
			remove(e, path)
		}
	case map[string]any:
		if len(path) == 1 {
			delete(t, path[0])
			return
		}
		remove(t[path[0]], path[1:])
	}
}

// redisAddr is where the Redis of the flow is.
func (r *Runner) redisAddr() (string, error) {
	c, err := infra.In(r.LW, "redis")
	if err != nil {
		return "", err
	}
	o := c.Outputs("", "")
	return o["host"] + ":" + o["port"], nil
}

func (r *Runner) redisExec(st flowyard.Step) error {
	addr, err := r.redisAddr()
	if err != nil {
		return err
	}
	args := st.Args
	if st.HasBody { // the last argument: JSON, or the text as it is
		args = append(slices.Clone(args), jsonmatch.Text(st.Body))
	}
	_, err = r.Agent.Redis(agentapi.RedisRequest{Addr: addr, Args: args})
	return err
}

func (r *Runner) checkRedis(st flowyard.Step, vars jsonmatch.Vars) (found, error) {
	addr, err := r.redisAddr()
	if err != nil {
		return found{}, err
	}
	res, err := r.Agent.Redis(agentapi.RedisRequest{Addr: addr, Pattern: st.RedisKey})
	if err != nil {
		return found{}, err
	}
	if st.Absent {
		if len(res.Keys) > 0 {
			return found{why: fmt.Sprintf("the Redis key %q is still there", res.Keys[0].Name)}, nil
		}
		return found{n: 1}, nil
	}
	var got found
	var near []string
	for _, k := range res.Keys {
		want, exact := jsonmatch.Inside(st.Body)
		value := loosen(want, plain(k.Value))
		if problem := expiry(st.Expiry, k.TTLMS); problem != "" {
			near = append(near, k.Name+" "+problem)
			continue
		}
		var captured jsonmatch.Vars
		if st.HasBody {
			var d []string
			if k.Type == "set" {
				want = sorted(want)
			}
			if exact {
				want = map[string]any{jsonmatch.Exactly: want}
			}
			if d, captured = jsonmatch.MatchVars(want, value, vars); len(d) > 0 {
				near = append(near, fmt.Sprintf("%s differs: %s (got %s)", k.Name, strings.Join(d, "; "), short(jsonmatch.Text(value))))
				continue
			}
		} else if text, ok := value.(string); ok {
			if v, err := jsonmatch.Decode(text); err == nil {
				value = v
			}
		}
		got.add(st, captured, value)
	}
	got.why = fmt.Sprintf("no Redis key matches %q", st.RedisKey)
	if len(near) > 0 {
		got.why += "; closest:\n" + strings.Join(near[:min(len(near), 5)], "\n")
	} else if len(res.Others) > 0 {
		got.why += "; there are: " + strings.Join(res.Others, ", ")
	} else {
		got.why += "; Redis is empty"
	}
	return got, nil
}

// expiry says what is wrong with when a key ends.
func expiry(want flowyard.Expiry, ttlMS int64) string {
	has := (time.Duration(ttlMS) * time.Millisecond).Round(time.Second)
	switch {
	case !want.Checked || (want.Never && ttlMS < 0):
		return ""
	case want.Never:
		return fmt.Sprintf("expires in %s, expected never", has)
	case ttlMS < 0:
		return fmt.Sprintf("never expires, expected in %s", want.In)
	case (has - want.In).Abs() > want.Within:
		return fmt.Sprintf("expires in %s, expected in %s (within %s)", has, want.In, want.Within)
	}
	return ""
}

// plain is a value as JSON has it.
func plain(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return v
	}
	out, err := jsonmatch.Decode(string(b))
	if err != nil {
		return v
	}
	return out
}

// loosen reads as JSON the texts that are compared with something else: Redis only has texts.
func loosen(expected, actual any) any {
	expected, _ = jsonmatch.Inside(expected)
	switch t := actual.(type) {
	case string:
		if _, text := expected.(string); text || expected == nil {
			return t
		}
		if v, err := jsonmatch.Decode(t); err == nil {
			return v
		}
	case map[string]any:
		if want, ok := expected.(map[string]any); ok {
			for k, v := range t {
				t[k] = loosen(want[k], v)
			}
		}
	case []any:
		if want, ok := expected.([]any); ok && len(want) > 0 {
			for i, v := range t {
				t[i] = loosen(want[min(i, len(want)-1)], v)
			}
		}
	}
	return actual
}

// sorted gives a list the order that the members of a set come in.
func sorted(v any) any {
	list, ok := v.([]any)
	if !ok {
		return v
	}
	list = slices.Clone(list)
	slices.SortFunc(list, func(a, b any) int { return strings.Compare(jsonmatch.Text(a), jsonmatch.Text(b)) })
	return list
}

// poll asks an endpoint of a service, directly: the call is not one of the flow, so it is not recorded.
func (r *Runner) poll(service string, port int, st flowyard.Step, accept string) (agentapi.HTTPResult, error) {
	headers := map[string]string{"Accept": accept}
	for k, v := range st.Headers {
		headers[k] = v
	}
	host := service
	if svc, err := r.LW.Service(service); err == nil && !svc.Manifest.Worker {
		host += "-real"
	}
	res, err := r.Agent.HTTP(agentapi.HTTPAction{Service: host, Port: port, Method: st.Method, Path: st.Path, Headers: headers,
		TimeoutMS: (10 * time.Second).Milliseconds()})
	r.readResponse(service, st.Method, st.Path, &res)
	return res, err
}

func (r *Runner) checkEndpoint(st flowyard.Step, vars jsonmatch.Vars) (found, error) {
	svc, err := r.LW.Service(st.Service)
	if err != nil {
		return found{}, err
	}
	request := st
	request.Headers = nil // those of the line are of the response
	res, err := r.poll(st.Service, svc.Manifest.Port, request, "application/json, */*")
	if err != nil { // it may be starting
		return found{why: err.Error()}, nil
	}
	if res.Status != st.Status {
		return found{why: fmt.Sprintf("%s %s of [%s] responded %d, expected %d: %s", st.Method, st.Path, st.Service, res.Status, st.Status, short(res.Body))}, nil
	}
	if st.Pattern != nil && !st.Pattern.MatchString(res.Body) {
		return found{why: fmt.Sprintf("the response of %s %s does not match %q (got %s)", st.Method, st.Path, st.Pattern, short(res.Body))}, nil
	}
	why, captured := diff(st, res.Headers, res.Body, "response", vars)
	if why != "" {
		return found{why: why}, nil
	}
	var got found
	got.add(st, captured, text(res.Body))
	return got, nil
}

// text is a JSON value, or the text itself when it is not JSON.
func text(s string) any {
	if v, err := jsonmatch.Decode(s); err == nil {
		return v
	}
	return s
}

// reading is what a metric has: the sum of the series that match.
type reading struct {
	value  float64
	series int
	other  string // what there is, when no series matches
}

func (r *Runner) metric(st flowyard.Step) (reading, error) {
	svc, err := r.LW.Service(st.Service)
	if err != nil {
		return reading{}, err
	}
	path, port := svc.Manifest.MetricsAt()
	res, err := r.poll(st.Service, port, flowyard.Step{Method: "GET", Path: path}, "text/plain")
	if err != nil {
		return reading{}, fmt.Errorf("the metrics of [%s]: %w", st.Service, err)
	}
	if res.Status != 200 {
		return reading{}, fmt.Errorf("the metrics of [%s]: GET %s on the port %d answered %d; set 'metrics: {path, port}' in its envyard.yaml",
			st.Service, path, port, res.Status)
	}
	return readMetric(res.Body, st.Metric), nil
}

// readMetric reads the text format of Prometheus and OpenMetrics.
func readMetric(text string, m flowyard.Metric) reading {
	var out reading
	var labels, names []string
	for line := range strings.Lines(text) {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		name, has, rest := series(line)
		if name != m.MetricName {
			if strings.Contains(name, m.MetricName) && !slices.Contains(names, name) {
				names = append(names, name)
			}
			continue
		}
		matches := true
		for k, v := range m.Labels {
			matches = matches && has[k] == v
		}
		if !matches {
			labels = append(labels, line)
			continue
		}
		number, _, _ := strings.Cut(strings.TrimSpace(rest), " ") // a timestamp may come after it
		if v, err := strconv.ParseFloat(number, 64); err == nil {
			out.value += v
			out.series++
		}
	}
	switch {
	case out.series > 0:
	case len(labels) > 0:
		out.other = "; there is no series with these labels, only:\n" + strings.Join(labels[:min(len(labels), 5)], "\n")
	case len(names) > 0:
		out.other = "; there is no metric with this name, but there is " + strings.Join(names[:min(len(names), 5)], ", ")
	default:
		out.other = "; there is no metric with this name"
	}
	return out
}

// series splits `name{label="value"} 1`.
func series(line string) (name string, labels map[string]string, rest string) {
	i := strings.IndexAny(line, "{ \t")
	if i < 0 {
		return line, nil, ""
	}
	name, rest = line[:i], line[i:]
	if rest[0] != '{' {
		return name, nil, rest
	}
	labels = map[string]string{}
	rest = rest[1:]
	for {
		rest = strings.TrimLeft(rest, ", \t")
		if strings.HasPrefix(rest, "}") {
			return name, labels, rest[1:]
		}
		key, after, ok := strings.Cut(rest, "=")
		quoted, err := strconv.QuotedPrefix(after)
		if !ok || err != nil {
			return name, labels, ""
		}
		labels[strings.TrimSpace(key)], _ = strconv.Unquote(quoted)
		rest = after[len(quoted):]
	}
}

// checkMetric compares a metric with what it was before the trigger, or with a value.
func (r *Runner) checkMetric(st flowyard.Step, from float64) (found, error) {
	m, err := r.metric(st)
	if err != nil {
		return found{}, err
	}
	number := func(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }
	same := func(a, b float64) bool { return math.Abs(a-b) <= 1e-9*max(1, math.Abs(a), math.Abs(b)) }
	delta := m.value - from
	var got found
	ok, what := false, ""
	switch st.Change {
	case flowyard.IncreasesBy, flowyard.DoesNotChange:
		ok = same(delta, st.Value)
		got.why = fmt.Sprintf("%s changed by %s (%s -> %s), expected %s%s", st.MetricName, number(delta), number(from),
			number(m.value), number(st.Value), m.other)
		if !ok && delta > st.Value {
			got.n = st.Max + 1 // it only goes up
			return got, nil
		}
	case flowyard.Is:
		ok, what = same(m.value, st.Value), ""
	case flowyard.IsAtLeast:
		ok, what = m.value >= st.Value, "at least "
	case flowyard.IsAtMost:
		ok, what = m.value <= st.Value, "at most "
	}
	if got.why == "" {
		got.why = fmt.Sprintf("%s is %s, expected %s%s%s", st.MetricName, number(m.value), what, number(st.Value), m.other)
	}
	if ok {
		got.add(st, nil, json.Number(number(m.value)))
	}
	return got, nil
}
