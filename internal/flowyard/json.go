package flowyard

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

func decodeJSON(s string) (any, error) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, fmt.Errorf("unexpected text after the JSON value")
	}
	return v, nil
}

// joinJSON appends the following lines that belong to the instruction: while the JSON after 'headers' or 'with'
// has unbalanced brackets, and those that start with 'headers {', 'with {', 'and {', 'without (', 'as $' or 'outputs to ('.
// It returns the joined text and how many extra lines were consumed.
func joinJSON(text string, rest []source) (string, int) {
	var buf bytes.Buffer
	buf.WriteString(text)
	depth := 0
	if strings.Contains(text, "[MONGO]") { // its JSON does not come after a word
		depth = bracketDepth(text)
	} else if i := firstWord(text, "headers", "with"); i >= 0 {
		depth = bracketDepth(text[i:])
	}
	n := 0
	for n < len(rest) && (depth > 0 || continuationRe.MatchString(rest[n].text)) {
		next := rest[n].text
		n++
		buf.WriteString("\n")
		buf.WriteString(next)
		depth += bracketDepth(next)
	}
	return buf.String(), n
}

var continuationRe = regexp.MustCompile(`^\s*(headers\s+\{|with\s+[\[{"$]|with\s+(?:raw|exactly)\s|and\s+\{|without\s+\(|as\s+\$|outputs\s+to\s+\()`)

// firstWord returns where the first of the words starts, outside JSON and quoted strings, or -1.
func firstWord(s string, words ...string) int {
	depth, inStr, esc := 0, false, false
	space := func(i int) bool { return i >= len(s) || strings.ContainsRune(" \t\n", rune(s[i])) }
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case esc:
			esc = false
		case inStr:
			esc, inStr = c == '\\', c != '"'
		case c == '"':
			inStr = true
		case c == '{' || c == '[':
			depth++
		case c == '}' || c == ']':
			depth--
		case depth == 0 && i > 0 && space(i-1):
			for _, w := range words {
				if strings.HasPrefix(s[i:], w) && space(i+len(w)) {
					return i
				}
			}
		}
	}
	return -1
}

// cutTail splits "<head> headers {...} with <json>" (both optional).
func cutTail(text string) (head string, headers map[string]string, body string, err error) {
	i := firstWord(text, "headers", "with")
	if i < 0 {
		return text, nil, "", nil
	}
	head, rest := strings.TrimSpace(text[:i]), text[i:]
	if after, ok := strings.CutPrefix(rest, "headers"); ok {
		dec := json.NewDecoder(strings.NewReader(after))
		raw := map[string]any{}
		if err := dec.Decode(&raw); err != nil {
			return head, nil, "", fmt.Errorf("invalid JSON after 'headers': %w", err)
		}
		headers = map[string]string{}
		for k, v := range raw {
			s, ok := v.(string)
			if !ok {
				return head, nil, "", fmt.Errorf("the value of header '%s' must be a string", k)
			}
			headers[k] = s
		}
		rest = strings.TrimSpace(after[dec.InputOffset():])
		if rest == "" {
			return head, headers, "", nil
		}
	}
	body, ok := strings.CutPrefix(rest, "with")
	if !ok {
		return head, headers, "", fmt.Errorf("expected 'with' after the headers: %s", short(rest))
	}
	return head, headers, strings.TrimSpace(body), nil
}
