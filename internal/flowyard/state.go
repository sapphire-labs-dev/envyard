package flowyard

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Instructions about what is inside a service or its infrastructure: Redis, metrics and endpoints; and those that make a
// service fail.

var (
	labelRe   = regexp.MustCompile(`([A-Za-z_][A-Za-z0-9_]*)\s*=\s*("(?:[^"\\]|\\.)*")`)
	expiresRe = regexp.MustCompile(`^(?:(never)\s+expires|expires\s+in\s+(\S+?)(?:\s+within\s+(\S+))?)$`)
)

// waits are the commands of Redis that do not end, or that leave the connection in another state.
var waits = []string{"SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "MONITOR", "BLPOP", "BRPOP", "BLMOVE", "BLMPOP", "BRPOPLPUSH",
	"BZPOPMIN", "BZPOPMAX", "BZMPOP", "WAIT", "MULTI", "SHUTDOWN", "SYNC", "PSYNC"}

func readRedisExec(st *Step, m []string) (string, error) {
	st.Kind = RedisExec
	if st.Role == Expectation {
		return "", errors.New("'executes' is an action; to check Redis use: Then [REDIS] key \"...\" with ...")
	}
	command, err := strconv.Unquote(m[0])
	if err != nil {
		return "", fmt.Errorf("invalid Redis command: %w", err)
	}
	if st.Args, err = splitArgs(command); err != nil {
		return "", err
	}
	if len(st.Args) == 0 {
		return "", errors.New("the Redis command is empty")
	}
	if name := strings.ToUpper(st.Args[0]); slices.Contains(waits, name) {
		return "", fmt.Errorf("%s waits or changes the connection: it does not work here", name)
	}
	return m[1], nil
}

// splitArgs splits a command as redis-cli does: by spaces, but those between quotes.
func splitArgs(s string) ([]string, error) {
	var out []string
	var arg strings.Builder
	quote, in := rune(0), false
	for _, r := range s {
		switch {
		case quote != 0 && r == quote:
			quote = 0
		case quote != 0:
			arg.WriteRune(r)
		case r == '\'' || r == '"':
			quote, in = r, true
		case r == ' ' || r == '\t' || r == '\n':
			if in {
				out = append(out, arg.String())
				arg.Reset()
			}
			in = false
		default:
			arg.WriteRune(r)
			in = true
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("a %c is not closed in the Redis command", quote)
	}
	if in {
		out = append(out, arg.String())
	}
	return out, nil
}

func readRedisKey(st *Step, m []string) (_ string, err error) {
	st.Kind, st.Service, st.Absent = RedisKey, m[0], m[1] != ""
	if st.RedisKey, err = strconv.Unquote(m[2]); err != nil {
		return "", fmt.Errorf("invalid Redis key: %w", err)
	}
	if st.Role == Action {
		return "", errors.New("'key' is a check: use it with Then or Wait until (to change Redis, use [REDIS] executes \"SET ...\")")
	}
	if when := strings.TrimSpace(m[3]); when != "" {
		e := expiresRe.FindStringSubmatch(when)
		if e == nil {
			return "", fmt.Errorf("cannot understand '%s': use 'expires in 30d', 'expires in 1h within 5m' or 'never expires'", short(when))
		}
		st.Expiry = Expiry{Checked: true, Never: e[1] != ""}
		if !st.Expiry.Never {
			if st.Expiry.In, err = longDuration(e[2]); err != nil {
				return "", err
			}
			st.Expiry.Within = max(st.Expiry.In/10, time.Second)
			if e[3] != "" {
				if st.Expiry.Within, err = longDuration(e[3]); err != nil {
					return "", err
				}
			}
		}
	}
	if st.Absent && (st.Expiry.Checked || strings.TrimSpace(m[4]) != "" || st.As != "") {
		return "", errors.New("'no key' has only the key: there is nothing else to compare")
	}
	return m[4], nil
}

// longDuration also takes days: 30d.
func longDuration(s string) (time.Duration, error) {
	if days, ok := strings.CutSuffix(s, "d"); ok {
		if n, err := strconv.Atoi(days); err == nil && n > 0 {
			return time.Duration(n) * 24 * time.Hour, nil
		}
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("'%s' is not a duration like 10s, 5m, 2h or 30d", s)
	}
	return d, nil
}

func readMetrics(st *Step, m []string) (_ string, err error) {
	st.Kind, st.Service, st.MetricName = Metrics, m[0], m[1]
	if st.Role == Action {
		return "", errors.New("[METRICS] is a check: use it with Then or Wait until")
	}
	if inside := strings.Trim(m[2], "{} "); inside != "" {
		st.Labels = map[string]string{}
		for _, l := range labelRe.FindAllStringSubmatch(inside, -1) {
			if st.Labels[l[1]], err = strconv.Unquote(l[2]); err != nil {
				return "", fmt.Errorf("invalid label %s: %w", l[0], err)
			}
		}
		if strings.Trim(labelRe.ReplaceAllString(inside, ""), ", ") != "" {
			return "", fmt.Errorf("cannot understand the labels {%s}: use {name=\"value\", ...}", inside)
		}
	}
	what := strings.Join(strings.Fields(m[3]), " ")
	st.Change = map[string]Change{"increases by": IncreasesBy, "does not change": DoesNotChange, "is": Is,
		"is at least": IsAtLeast, "is at most": IsAtMost}[what]
	if st.Change == IncreasesBy || st.Change == DoesNotChange {
		st.Max = 1 // it has to stay so until the end
	}
	if st.Change == DoesNotChange {
		if m[4] != "" {
			return "", errors.New("'does not change' has no value")
		}
		return "", nil
	}
	if st.Value, err = strconv.ParseFloat(m[4], 64); err != nil {
		return "", fmt.Errorf("'%s' needs a number", what)
	}
	if st.Change == IncreasesBy && st.Value <= 0 {
		return "", errors.New("'increases by' needs a number above 0; for nothing, use 'does not change'")
	}
	return "", nil
}

func readHTTPPoll(st *Step, m []string) (_ string, err error) {
	st.Kind, st.Service = HTTPPoll, m[0]
	st.Status, _ = strconv.Atoi(m[3])
	if st.Role == Action {
		return "", errors.New("'responds' is a check: use it with Then or Wait until")
	}
	if err := readRequest(st, m[1], m[2]); err != nil {
		return "", err
	}
	if st.Method != "GET" && st.Method != "HEAD" {
		return "", fmt.Errorf("Envyard asks this many times, until it matches: it has to be a GET, not a %s", st.Method)
	}
	if m[4] != "" {
		text, err := strconv.Unquote(m[4])
		if err != nil {
			return "", fmt.Errorf("invalid text after 'matching': %w", err)
		}
		if st.Pattern, err = regexp.Compile(text); err != nil {
			return "", fmt.Errorf("invalid regular expression after 'matching': %w", err)
		}
	}
	return m[5], nil
}

func readFault(st *Step, m []string) (_ string, err error) {
	st.Kind, st.Service = Fault, m[0]
	if st.Role == Expectation {
		return "", errors.New("Fault makes a service fail: write it before the When, without Then")
	}
	switch {
	case m[1] != "":
		st.Status, _ = strconv.Atoi(m[1])
	case m[3] != "":
		if st.Delay, err = longDuration(m[3]); err != nil {
			return "", err
		}
	case m[4] != "":
		st.Unreachable = true
	default:
		st.Ends = true
	}
	return m[2], nil
}

func readRestart(st *Step, m []string) (string, error) {
	st.Kind, st.Service = Restart, m[0]
	if st.Role == Expectation {
		return "", errors.New("Restart is something Envyard does: write it before the When, without Then")
	}
	return m[1], nil
}

var fromVar = regexp.MustCompile(`^\$([A-Za-z_][A-Za-z0-9_]*)(?:\s+|$)`)

// readBody reads what comes after "with": a JSON value or, in an action, a variable with changes:
// $order and {"id": "2"} without ("debug", "customer.email").
func readBody(st *Step, body string) error {
	body = strings.TrimSpace(body)
	m := fromVar.FindStringSubmatch(body)
	if m == nil {
		v, err := decodeJSON(body)
		if err != nil {
			return fmt.Errorf("invalid JSON after 'with': %w", err)
		}
		st.Body, st.HasBody = v, true
		return nil
	}
	if st.Role == Expectation {
		return fmt.Errorf("to compare with a variable, write it as a JSON string: \"$%s\"", m[1])
	}
	st.From, st.HasBody = m[1], true
	rest := strings.TrimSpace(body[len(m[0]):])
	if after, ok := strings.CutPrefix(rest, "and"); ok {
		dec := json.NewDecoder(strings.NewReader(after))
		dec.UseNumber()
		changes := map[string]any{}
		if err := dec.Decode(&changes); err != nil {
			return fmt.Errorf("invalid JSON object after 'and': %w", err)
		}
		st.Body, rest = changes, strings.TrimSpace(after[dec.InputOffset():])
	}
	if after, ok := strings.CutPrefix(rest, "without"); ok {
		list := strings.TrimSpace(after)
		if !strings.HasPrefix(list, "(") || !strings.HasSuffix(list, ")") ||
			json.Unmarshal([]byte("["+list[1:len(list)-1]+"]"), &st.Without) != nil || len(st.Without) == 0 {
			return errors.New("after 'without' goes a list of fields: without (\"debug\", \"customer.email\")")
		}
		rest = ""
	}
	if rest != "" {
		return fmt.Errorf("cannot understand '%s' after $%s: use 'and {...}' to change fields and 'without (\"...\")' to take them away", short(rest), st.From)
	}
	return nil
}
